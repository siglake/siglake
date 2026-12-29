//! The last line before the kernel's: a question given up for the memory
//! the reader holds, whatever was counted of it.
//!
//! What questions may hold is counted, step by step, and a question that
//! asks for more than there is, is refused ([`crate::held`]). That is the
//! rule, and it is told early and to the one that asks. It holds as far as
//! each step says what it takes. Some of DataFusion's do not, and one
//! question at such a step had the reader ended with every other question
//! it was answering: in two seconds, in a pod of 8 GiB.
//!
//! So the reader's memory is watched as well: by a thread of its own, since
//! those that answer questions may all be at work, every few milliseconds
//! while a question is under way. Where the process holds more than the mark
//! past which no question is given more ([`crate::held::full_for`]), the
//! question that has taken the most is given up ([`Watch::look`]). Which that
//! is the allocator tells ([`crate::whose`]), and no step has to.
//!
//! It may be told to look ahead ([`crate::Options::memory_ahead_ms`]), and
//! then goes by what the process would come to in so long at the pace it has
//! grown for the last [`PACE`], once it holds half the mark. As it comes it
//! does not: growth ends more often than it goes on, and a question that
//! fits is not to be given up for one that would not have.
//!
//! What it held is given back as its tasks end, each where it next comes to
//! a stop. Until it is, or [`BACK`] has gone by, that much is taken to be on
//! its way back, and another question is given up only if the memory would be
//! past the mark without it. The allocator is asked to hand on to the system
//! what is freed so, or the process would seem to hold it still.
//!
//! A question is not given up for what is not a question's. Where none
//! holds a [`WORTH`]th of the mark, and all of them together less than a
//! [`TOGETHER`]th, what the reader keeps between questions is let go of
//! instead, and the allocator asked for what it holds of freed memory.
//!
//! What this cannot do is stop a step in the middle. A question that takes
//! some gigabytes in one step, between one look at a batch and the next, is
//! given up when the step is over, if the reader lives so long; and sixteen
//! that each take half of one as they begin are past the mark and the most
//! there is before the first of them has stopped. To fail an
//! allocation, or to have it wait, was not thought safe: DataFusion takes
//! neither, and other questions wait for locks a step may hold.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed, Ordering::SeqCst};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::{Duration, Instant};

use crate::asked::Refused;
use crate::held::Own;
use crate::whose::Number;
use crate::Unanswered;

/// Over how long the pace is measured: growth that lasted no longer is not
/// taken for one that goes on.
const PACE: Duration = Duration::from_millis(50);

/// How long what a question held may take to come back before the next is
/// given up.
const BACK: Duration = Duration::from_millis(400);

/// The part of the mark that a question is given up for, and the part that
/// all of them hold together where the largest is given up holding less.
const WORTH: u64 = 24;
const TOGETHER: u64 = 4;

/// How often the memory is read: far from the mark, and near it.
const FAR: Duration = Duration::from_millis(10);
const NEAR: Duration = Duration::from_millis(2);

/// No more often than this is the allocator asked for what was freed, and
/// what the reader keeps let go of.
const ASKED: Duration = Duration::from_millis(100);
const LET_GO: Duration = Duration::from_secs(1);

/// A question under way, as the watch knows it.
#[derive(Debug)]
pub(crate) struct Question {
    number: Number,
    /// What its steps count, for a reader whose allocator does not say.
    own: Mutex<Weak<Own>>,
    over: AtomicBool,
    /// Its plan is made and is being run; and the bytes of the texts that were
    /// worked out as it was made.
    runs: AtomicBool,
    planned: AtomicU64,
    /// Its plan is what is asked for (`explain`).
    explained: AtomicBool,
    /// Why one of them was not made, where that ends the question.
    refused: OnceLock<Refused>,
    /// What it held, in bytes, when it was given up, and why it was.
    why: OnceLock<(u64, String)>,
    told: tokio::sync::Notify,
}

impl Question {
    pub(crate) fn number(&self) -> &Number {
        &self.number
    }

    /// `own` is what its steps count from now on.
    pub(crate) fn counts(&self, own: &Arc<Own>) {
        *self.own.lock().expect("a question's count") = Arc::downgrade(own);
        // Given up before: what is begun after that is refused.
        if self.is_over() {
            own.let_go();
        }
    }

    /// What its steps count, for one that works outside a plan's.
    pub(crate) fn own(&self) -> Option<Arc<Own>> {
        self.own.lock().expect("a question's count").upgrade()
    }

    /// Its plan is being made: for the first time, or anew.
    pub(crate) fn plans(&self) {
        self.runs.store(false, SeqCst);
        self.planned.store(0, SeqCst);
    }

    /// Its plan is made, and is run from here on: unless a part of it was not,
    /// and it is not a plan of what was asked.
    pub(crate) fn runs(&self) -> std::result::Result<(), Refused> {
        self.runs.store(true, SeqCst);
        self.refused().cloned().map_or(Ok(()), Err)
    }

    pub(crate) fn is_run(&self) -> bool {
        self.runs.load(SeqCst)
    }

    /// It is asked for its plan, which writes out what is worked out for it.
    pub(crate) fn explains(&self) {
        self.explained.store(true, SeqCst);
    }

    pub(crate) fn is_explained(&self) -> bool {
        self.explained.load(SeqCst)
    }

    /// A text of `bytes` is worked out of others of `given`, as the plan is
    /// made: how many are held in it then.
    pub(crate) fn planned(&self, bytes: u64, given: u64) -> u64 {
        let with = |planned: u64| planned.saturating_add(bytes).saturating_sub(given);
        with(self.planned.try_update(SeqCst, SeqCst, |planned| Some(with(planned))).unwrap_or(0))
    }

    /// What its plan is to hold is not made, for `why`: the making of the plan
    /// ends where it next asks ([`crate::asked::StillAsked`]).
    pub(crate) fn refuse(&self, why: Refused) {
        let _ = self.refused.set(why);
    }

    pub(crate) fn refused(&self) -> Option<&Refused> {
        self.refused.get()
    }

    /// What it holds: as the allocator says, or as its steps count where that
    /// is more.
    fn holds(&self) -> u64 {
        self.number.bytes().max(self.own().map_or(0, |own| own.held() as u64))
    }

    /// The most it is known to have held: as its steps counted it, or as it was
    /// when it was given up, or is.
    pub(crate) fn had(&self) -> u64 {
        self.holds().max(self.why.get().map_or(0, |(held, _)| *held)).max(self.own().map_or(0, |own| own.most() as u64))
    }

    /// Whether it was given up.
    pub(crate) fn is_over(&self) -> bool {
        self.over.load(SeqCst)
    }

    /// It is given up, holding `held` bytes, for `why`: its steps are refused
    /// what they ask for from here on, its tasks go no further, and whoever
    /// waits for its answer is told.
    pub(crate) fn give_up(&self, held: u64, why: String) {
        let _ = self.why.set((held, why));
        self.over.store(true, SeqCst);
        if let Some(own) = self.own() {
            own.let_go();
        }
        // One waits at the most, and may come to wait after this.
        self.told.notify_one();
    }

    fn why(&self) -> Unanswered {
        let (held, why) = self.why.get().cloned().unwrap_or_default();
        Unanswered::Memory(anyhow::Error::msg(format!("the question was given up: it held {} MiB, more than any other, as the reader came near the most memory it may hold{}{why}", held >> 20, crate::held::OF_ALL)))
    }

    /// What `work` comes to, unless the question is given up before it has
    /// ended or as it does: an answer whose tasks were stopped may look
    /// whole. `work` is let go of before that is told.
    pub(crate) async fn or_over<T>(self: &Arc<Self>, work: impl std::future::Future<Output = Result<T, Unanswered>> + Send) -> Result<T, Unanswered> {
        if self.is_over() {
            return Err(self.why());
        }
        let work = crate::whose::done_for(self.clone(), work);
        let came = tokio::select! {
            biased;
            () = self.told.notified() => None,
            came = work => Some(came),
        };
        match came {
            Some(came) if !self.is_over() => came,
            _ => Err(self.why()),
        }
    }
}

/// The watch of a reader's memory: see the module.
pub(crate) struct Watch {
    /// The mark (0: none), what reads what the process holds, and what has
    /// the allocator give back: having let go first, where it is told to, of
    /// what the reader keeps between questions.
    full: u64,
    /// How far ahead the memory is reckoned.
    ahead: Duration,
    read: Box<dyn Fn() -> u64 + Send + Sync>,
    give: Arc<dyn Fn(bool) + Send + Sync>,
    questions: Mutex<Vec<Weak<Question>>>,
    thread: OnceLock<std::thread::Thread>,
    /// The thread waits for a question to begin.
    idle: AtomicBool,
    /// The allocator is at it.
    giving: Arc<AtomicBool>,
    given_up: AtomicU64,
    unaccounted: AtomicU64,
}

/// What the watch has seen.
#[derive(Default)]
struct Seen {
    /// What the process held, when, for the last [`PACE`].
    held: std::collections::VecDeque<(Instant, u64)>,
    /// The questions given up of which what they held, so many bytes then,
    /// is on its way back, and when that was; and the bytes that are the
    /// allocator's by now, and that it is handing on.
    given_up: Vec<(Weak<Question>, u64, Instant)>,
    freed: u64,
    /// When the allocator was asked last, and when what is kept was last let
    /// go of.
    asked: Option<Instant>,
    let_go: Option<Instant>,
    /// The thread the allocator was asked on last.
    back: Option<std::thread::JoinHandle<()>>,
}

impl Drop for Seen {
    fn drop(&mut self) {
        self.join();
    }
}

impl Seen {
    /// Wait for that thread to be over, which it is but for its end where
    /// [`Watch::giving`] says so: one let go of as it ends may be detached
    /// when it is gone ([`crate::joined`]).
    fn join(&mut self) {
        if let Some(back) = self.back.take() {
            let _ = back.join();
        }
    }

    /// What the process will hold `ahead` of `now`, when it holds `held`: what
    /// it holds, where it did not grow all of [`PACE`] through.
    fn ahead(&mut self, now: Instant, held: u64, ahead: Duration) -> u64 {
        self.held.push_back((now, held));
        while self.held.get(1).is_some_and(|(at, _)| now.duration_since(*at) >= PACE) {
            self.held.pop_front();
        }
        let grown = |from: Option<&(Instant, u64)>| {
            let (at, then) = from.copied().unwrap_or((now, held));
            let took = now.duration_since(at).as_secs_f64();
            if took > 0.0 { held.saturating_sub(then) as f64 / took } else { 0.0 }
        };
        let (first, middle) = (self.held.front(), self.held.get(self.held.len() / 2));
        let long = first.is_some_and(|(at, _)| now.duration_since(*at) >= PACE);
        let pace = if long { grown(first).min(grown(middle)) } else { 0.0 };
        held + (pace * ahead.as_secs_f64()) as u64
    }
}

impl Watch {
    pub(crate) fn new(full: u64, ahead: Duration, read: impl Fn() -> u64 + Send + Sync + 'static, give: impl Fn(bool) + Send + Sync + 'static) -> Arc<Watch> {
        // Every task DataFusion begins from now on is known to be of the
        // question it is begun for. Set once in a program, for every reader.
        let _ = datafusion::common::runtime::set_join_set_tracer(&crate::whose::Tracer);
        Arc::new(Watch { full, ahead, read: Box::new(read), give: Arc::new(give), questions: Default::default(), thread: OnceLock::new(), idle: AtomicBool::new(false), giving: Default::default(), given_up: AtomicU64::new(0), unaccounted: AtomicU64::new(0) })
    }

    /// Times a question was given up, and times what the reader keeps was let
    /// go of because the questions did not account for what it held.
    pub(crate) fn counted(&self) -> (u64, u64) {
        (self.given_up.load(Relaxed), self.unaccounted.load(Relaxed))
    }

    /// A question begins: it is watched until it is let go of.
    pub(crate) fn begin(self: &Arc<Self>) -> Arc<Question> {
        let question = self.one_more();
        if self.full > 0 {
            let thread = self.thread.get_or_init(|| {
                let watch = Arc::downgrade(self);
                // A reader that cannot start the thread is as it was without it.
                match std::thread::Builder::new().name("memory-watch".into()).spawn(move || Watch::run(watch)) {
                    Ok(started) => started.thread().clone(),
                    Err(_) => std::thread::current(),
                }
            });
            if self.idle.swap(false, SeqCst) {
                thread.unpark();
            }
        }
        question
    }

    fn one_more(&self) -> Arc<Question> {
        // Told apart from the others only where they are watched.
        let number = if self.full > 0 { Number::new() } else { Number::none() };
        let question = Arc::new(Question { number, own: Mutex::new(Weak::new()), over: AtomicBool::new(false), runs: AtomicBool::new(false), planned: AtomicU64::new(0), explained: AtomicBool::new(false), refused: OnceLock::new(), why: OnceLock::new(), told: tokio::sync::Notify::new() });
        if self.full > 0 {
            self.questions.lock().expect("the questions watched").push(Arc::downgrade(&question));
        }
        question
    }

    fn run(watch: Weak<Watch>) {
        let mut seen = Seen::default();
        while let Some(here) = watch.upgrade() {
            let wait = here.look(&mut seen, Instant::now());
            drop(here);
            // Woken when a question begins; and now and then, for a reader
            // that has gone.
            std::thread::park_timeout(wait.unwrap_or(Duration::from_secs(1)));
        }
    }

    /// The questions under way, those that are over with tasks at work still
    /// among them.
    pub(crate) fn under_way(&self) -> Vec<Arc<Question>> {
        let mut questions = self.questions.lock().expect("the questions watched");
        questions.retain(|question| question.strong_count() > 0);
        questions.iter().filter_map(Weak::upgrade).collect()
    }

    /// What the questions under way hold together, `question` not among them.
    pub(crate) fn others(&self, question: Option<&Question>) -> u64 {
        self.under_way().iter().filter(|other| question.is_none_or(|question| !std::ptr::eq(Arc::as_ptr(other), question))).map(|other| other.holds()).sum()
    }

    /// Look at what the process holds, and give up a question if it must be.
    /// How long it is to the next look: none while no question is under way.
    fn look(&self, seen: &mut Seen, now: Instant) -> Option<Duration> {
        let questions = self.under_way();
        if questions.is_empty() {
            seen.held.clear();
            self.idle.store(true, SeqCst);
            // One that began since is seen by the next look.
            return self.under_way().first().map(|_| NEAR);
        }
        let held = (self.read)();
        let ahead = seen.ahead(now, held, self.ahead);
        if ahead <= self.full || held < self.full / 2 {
            return Some(if ahead > self.full / 4 * 3 { NEAR } else { FAR });
        }
        if !self.giving.load(SeqCst) {
            seen.freed = 0;
            let back = |(question, then, at): &(Weak<Question>, u64, Instant)| now.duration_since(*at) >= BACK || question.upgrade().is_none_or(|question| question.holds() < then / 8);
            let (back, coming): (Vec<_>, Vec<_>) = std::mem::take(&mut seen.given_up).into_iter().partition(back);
            seen.given_up = coming;
            if !back.is_empty() {
                // One that kept it longer than that may keep it.
                seen.freed = back.iter().filter(|(_, _, at)| now.duration_since(*at) < BACK).map(|(_, then, _)| then).sum();
                self.give(seen, now, false);
            }
        }
        let coming = seen.freed + seen.given_up.iter().map(|(_, then, _)| then).sum::<u64>();
        if ahead.saturating_sub(coming) <= self.full {
            return Some(NEAR);
        }
        let holding: Vec<(u64, &Arc<Question>)> = questions.iter().filter(|question| !question.is_over()).map(|question| (question.holds(), question)).collect();
        let together: u64 = holding.iter().map(|(holds, _)| holds).sum();
        match holding.into_iter().max_by_key(|(holds, _)| *holds) {
            Some((holds, question)) if holds >= self.full / WORTH || together >= self.full / TOGETHER => {
                let mut why = format!("the reader held {} MiB", held >> 20);
                if held <= self.full {
                    why += &format!(", and at the pace it grew would have held {} MiB {} ms later", ahead >> 20, self.ahead.as_millis());
                }
                why += &format!(", more than the {} MiB past which no question is given more", self.full >> 20);
                eprintln!("{why}: the question that held the most of it, {} MiB, is given up", holds >> 20);
                self.given_up.fetch_add(1, Relaxed);
                seen.given_up.push((Arc::downgrade(question), holds, now));
                question.give_up(holds, why);
            }
            _ => {
                let lately = |at: Option<Instant>, within: Duration| at.is_some_and(|at| now.duration_since(at) < within);
                if !self.giving.load(SeqCst) && !lately(seen.asked, ASKED) {
                    let kept = !lately(seen.let_go, LET_GO);
                    self.give(seen, now, kept);
                }
            }
        }
        Some(NEAR)
    }

    /// Have the allocator hand on what was freed, on a thread of its own, and
    /// the reader let go first of what it keeps where `kept`.
    fn give(&self, seen: &mut Seen, now: Instant, kept: bool) {
        seen.asked = Some(now);
        if kept {
            seen.let_go = Some(now);
            self.unaccounted.fetch_add(1, Relaxed);
        }
        self.giving.store(true, SeqCst);
        let (give, giving) = (self.give.clone(), self.giving.clone());
        seen.join();
        seen.back = std::thread::Builder::new()
            .name("memory-back".into())
            .spawn(move || {
                give(kept);
                giving.store(false, SeqCst);
            })
            .ok();
        if seen.back.is_none() {
            self.giving.store(false, SeqCst);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::whose::tests::taken_for;
    use std::sync::atomic::AtomicUsize;

    const MIB: u64 = 1 << 20;

    /// A watch with its mark at 1,000 MiB, which is looked with by hand and
    /// reckons `ahead` milliseconds: what
    /// it is told the process holds, and how often it had the allocator
    /// give back and the reader let go of what it keeps.
    fn watch(ahead: u64) -> (Arc<Watch>, Arc<AtomicU64>, Arc<[AtomicUsize; 2]>) {
        let (held, asked) = (Arc::new(AtomicU64::new(0)), Arc::new([AtomicUsize::new(0), AtomicUsize::new(0)]));
        let (read, counts) = (held.clone(), asked.clone());
        (Watch::new(1000 * MIB, Duration::from_millis(ahead), move || read.load(SeqCst), move |kept| _ = counts[usize::from(kept)].fetch_add(1, SeqCst)), held, asked)
    }

    /// Once the allocator has been asked.
    fn given(watch: &Watch) {
        while watch.giving.load(SeqCst) {
            std::thread::yield_now();
        }
    }

    /// The thread that has the allocator give back is kept, and waited for:
    /// before the next one is begun, and at the watch's end.
    #[test]
    fn the_thread_that_has_the_allocator_give_back_is_over_when_the_next_is_begun_and_at_the_end() {
        let ended = Arc::new(AtomicUsize::new(0));
        let slow = || {
            let ended = ended.clone();
            Some(std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(50));
                ended.fetch_add(1, SeqCst);
            }))
        };
        let (watch, _, asked) = watch(0);
        let mut seen = Seen::default();
        seen.back = slow();
        watch.give(&mut seen, Instant::now(), false);
        assert_eq!(ended.load(SeqCst), 1);
        given(&watch);
        assert!(seen.back.is_some() && asked[0].load(SeqCst) == 1);
        seen.join();
        seen.back = slow();
        drop(seen);
        assert_eq!(ended.load(SeqCst), 2);
    }

    #[test]
    fn past_the_mark_the_question_that_holds_the_most_is_given_up_and_no_more_than_must_be() {
        let (watch, held, asked) = watch(0);
        let (mut seen, began) = (Seen::default(), Instant::now());
        let at = |ms: u64| began + Duration::from_millis(ms);
        let [small, large, middle] = [(); 3].map(|()| watch.one_more());
        let _small = taken_for(&small, 60 * MIB);
        let of_large = taken_for(&large, 500 * MIB);
        let of_middle = taken_for(&middle, 300 * MIB);
        let over = || [&small, &large, &middle].map(|question| question.is_over());

        held.store(1000 * MIB, SeqCst);
        watch.look(&mut seen, at(0));
        assert_eq!(over(), [false; 3], "at the mark and not past it");
        held.store(1001 * MIB, SeqCst);
        watch.look(&mut seen, at(10));
        assert_eq!(over(), [false, true, false]);
        // What it held is on its way back: no other is given up for it,
        watch.look(&mut seen, at(12));
        held.store(1400 * MIB, SeqCst);
        watch.look(&mut seen, at(400));
        assert_eq!((over(), asked[0].load(SeqCst)), ([false, true, false], 0));
        // nor once it is the allocator's, which is asked for it.
        drop(of_large);
        watch.look(&mut seen, at(402));
        given(&watch);
        assert_eq!((over(), asked[0].load(SeqCst)), ([false, true, false], 1));
        // Another is where the memory is past the mark after that,
        watch.look(&mut seen, at(404));
        assert_eq!((over(), watch.counted()), ([false, true, true], (2, 0)));
        // or would be with what the last held back.
        held.store(1301 * MIB, SeqCst);
        watch.look(&mut seen, at(406));
        assert_eq!((over(), watch.counted()), ([true; 3], (3, 0)));
        drop(of_middle);
    }

    #[test]
    fn a_question_is_given_up_before_the_mark_only_where_the_reader_is_told_to_look_ahead() {
        // From so many MiB by so many a millisecond: what is held when a question is given up.
        let within = |ahead: u64, from: u64, by: u64, until: u64| {
            let (watch, held, _) = watch(ahead);
            let (mut seen, began) = (Seen::default(), Instant::now());
            let question = watch.one_more();
            let _of_it = taken_for(&question, 400 * MIB);
            for ms in 0..500 {
                held.store((from + (ms * by).min(until)) * MIB, SeqCst);
                watch.look(&mut seen, began + Duration::from_millis(ms));
                if question.is_over() {
                    return Some(from + (ms * by).min(until));
                }
            }
            None
        };
        // As it comes a question is left alone up to the mark, however fast the memory grows.
        assert_eq!((within(0, 500, 2, 500), within(0, 500, 2, 1000)), (None, Some(1002)));
        let until = |from, by, until| within(150, from, by, until);
        // 2 GB a second: 300 MiB before the mark.
        assert_eq!(until(500, 2, 1000), Some(702));
        assert_eq!(until(500, 1, 1000), Some(851));
        // Growth that ended is not taken to go on.
        assert_eq!(until(500, 20, 440), None);
        assert_eq!(until(500, 1, 340), None);
        // Nor is any before half the mark, however fast.
        assert_eq!((until(0, 10, 480), until(0, 10, 1000)), (None, Some(500)));
    }

    #[test]
    fn what_no_question_holds_is_asked_of_the_allocator_and_of_what_is_kept_and_no_question_is_given_up_for_it() {
        let (watch, held, asked) = watch(0);
        let (mut seen, began) = (Seen::default(), Instant::now());
        let questions: Vec<_> = (0..10).map(|_| watch.one_more()).collect();
        let mut of_them: Vec<_> = questions.iter().take(6).map(|question| taken_for(question, 40 * MIB)).collect();
        held.store(1100 * MIB, SeqCst);
        for ms in 0..1500 {
            watch.look(&mut seen, began + Duration::from_millis(ms));
            given(&watch);
        }
        assert!(questions.iter().all(|question| !question.is_over()));
        let [allocator, kept] = [0, 1].map(|n| asked[n].load(SeqCst));
        assert_eq!((kept, allocator, watch.counted()), (2, 13, (0, 2)));
        // Each holds little, and together they hold a quarter of the mark: one goes.
        of_them.push(taken_for(&questions[6], 41 * MIB));
        watch.look(&mut seen, began + Duration::from_millis(1500));
        assert_eq!(questions.iter().map(|question| question.is_over()).collect::<Vec<_>>(), (0..10).map(|n| n == 6).collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn a_question_that_was_given_up_has_no_answer_however_whole_it_looks() {
        let (watch, ..) = watch(0);
        let question = watch.one_more();
        assert_eq!(question.or_over(async { Ok(7) }).await.ok(), Some(7));
        // Given up as its work ends,
        let work = async {
            question.give_up(600 * MIB, "the reader held 1001 MiB".into());
            Ok(7)
        };
        let Err(Unanswered::Memory(said)) = question.or_over(work).await else { panic!("an answer") };
        assert_eq!(said.to_string(), "the question was given up: it held 600 MiB, more than any other, as the reader came near the most memory it may hold: of every question's, the reader held 1001 MiB");
        // and before any more of it is begun.
        let begun = AtomicBool::new(false);
        let work = async { Ok(begun.swap(true, SeqCst)) };
        assert!(matches!(question.or_over(work).await, Err(Unanswered::Memory(_))) && !begun.load(SeqCst));
        // One whose work waits for what will not come is told, and what it held is let go of.
        let (question, held) = (watch.one_more(), Arc::new(()));
        let (of_it, waits) = (held.clone(), question.clone());
        let work = tokio::spawn(async move {
            waits
                .or_over(async {
                    let _of_it = of_it;
                    std::future::pending::<Result<(), _>>().await
                })
                .await
        });
        tokio::task::yield_now().await;
        question.give_up(1, String::new());
        assert!(matches!(work.await.unwrap(), Err(Unanswered::Memory(_))));
        assert_eq!(Arc::strong_count(&held), 1);
    }

    /// A reader whose mark is one byte: every question is past it from its
    /// first look on.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_reader_past_its_mark_gives_up_a_question_that_asks_for_nothing() {
        use crate::{Engine, Options, Within};
        let engine = Engine::with_catalog(&[], &Options { memory_full_bytes: 1, ..Options::default() }, None).unwrap();
        // It would go on for some hours, and no step of it asks for memory.
        let endless = "select value from range(0, 100000000000000) where value < 0";
        for workspaces in [None, Some("*"), Some("acme")].map(|may| may.map(|may| Arc::from(vec![may.to_string()]))) {
            let whole = workspaces.as_ref().is_none_or(|may: &Arc<[String]>| may[0] == "*");
            let within = || Within { workspaces: workspaces.clone(), ..Within::default() };
            // The look may come as its plan is made.
            let mut rows = loop {
                match engine.rows_within(endless, within()).await {
                    Ok(rows) => break rows,
                    Err(why) => assert!(matches!(why, Unanswered::Memory(_)), "{why}"),
                }
            };
            let told = [engine.run_within(endless, within()).await.err(), rows.next().await.and_then(Result::err)];
            for why in told {
                let Some(Unanswered::Memory(said)) = why else { panic!("not given up: {why:?}") };
                let said = said.to_string();
                // What the whole reader holds is for an asker who may ask of every workspace.
                assert!(said.starts_with("the question was given up: it held ") && said.contains("the reader held") == whole, "{said}");
            }
            assert!(rows.next().await.is_none());
        }
        assert!(engine.given_up().0 >= 6);
        assert_eq!(engine.questions_memory(), 0);
    }
}
