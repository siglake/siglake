//! The reader's thread that has the allocator give back.
//!
//! What a question frees is the allocator's before it is the system's
//! again. The allocator has no clock of its own: what is freed waits in
//! its arena, and once a second has passed since the first of what waits
//! there was freed, all of it is handed back to the system by whichever of
//! the program's threads next gives the allocator the occasion, which is a
//! thread that frees a page of memory or leaves one to the others. Handing
//! back takes time in the kernel, about twenty milliseconds for a
//! gigabyte. In a reader that had been left alone for a second that thread
//! was the next question's, and its asker waited.
//!
//! So the reader gives the occasion itself, on this thread, which answers
//! nobody: every [`EVERY`] for [`FOR`] after something has come about that
//! frees memory ([`Why`]), and not otherwise. It asks for what has come
//! due and never for more ([`siglake::heap::Give::Due`]): what waits is
//! handed back when the allocator would have handed it back, by another
//! thread.
//!
//! This is the one place from which the reader asks its allocator to give
//! back for a reason that is no question's own, and
//! [`siglake::heap::collect`] the one way it is asked. Another reason is
//! another [`Why`], with what it asks for in [`Giving::ask`] and
//! [`Shared::turn`]: the thread is there for it.
//!
//! The allocator lets one thread at a time go through its arenas, and one
//! that comes while another does passes them over. A reader past the mark
//! of its whole memory asks for all that waits before it tells a question
//! that it failed ([`crate::held::Full`]), and an asking that came while
//! this thread's turn was inside the arenas, which it is only where
//! something has come due, would hand back next to nothing. It does not
//! come in a turn: [`siglake::heap::collect`] is asked by one thread at a
//! time, so that asking waits for this thread's turn to end, and this
//! thread for that asking, after which nothing is due. The two were not
//! seen to meet without that, and any other thread of the reader's that
//! the allocator goes through its arenas on can still be met as before
//! ([`siglake::heap::collect`] says which those are).

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use siglake::heap::Give;

/// How often the allocator is given its occasion while it is given it.
/// What has come due is then handed back by this thread unless one that
/// answers a question frees a page in the same hundredth of a second.
const EVERY: Duration = Duration::from_millis(10);

/// For how long after the last reason. The allocator hands back what
/// waits in an arena a second after the first of it was freed, and what
/// is freed while it does so a second after that: three seconds are both,
/// and half a second more.
const FOR: Duration = Duration::from_secs(3);

/// Why the allocator is to be given its occasion.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Why {
    /// A question has ended and the reader has let go of what it does not
    /// keep ([`crate::settle`]): what the question held and what was let
    /// go of for it is freed, and comes due within the second.
    Ended,
}

/// The reader's hold on the thread: when it is dropped the thread ends.
pub(crate) struct Giving(Arc<Shared>);

struct Shared {
    /// What asks the allocator, how often, and for how long after a
    /// reason: the allocator's own and the times above, but for a test.
    give: fn(Give) -> (u64, u64),
    every: Duration,
    lasts: Duration,
    /// What the times below are counted from, in milliseconds.
    began: Instant,
    /// Until when the allocator is given its occasion: 0, not at all.
    until: AtomicU64,
    /// The thread, once there has been a reason; whether it waits for one;
    /// and whether the reader has gone.
    thread: OnceLock<std::thread::Thread>,
    parked: AtomicBool,
    closed: AtomicBool,
    /// For the tests alone, since nothing in the reader goes by them: the
    /// reasons there have been, the occasions given, and how often the
    /// thread has looked whether a reason is in force.
    #[cfg(test)]
    asked: AtomicU64,
    #[cfg(test)]
    given: AtomicU64,
    #[cfg(test)]
    looks: AtomicU64,
}

impl Giving {
    /// The allocator itself is asked, the one way it is, and nothing
    /// stands between: what the thread asks for is what the allocator is
    /// asked for.
    pub(crate) fn new() -> Giving {
        Giving::every(siglake::heap::collect, EVERY, FOR)
    }

    fn every(give: fn(Give) -> (u64, u64), every: Duration, lasts: Duration) -> Giving {
        Giving(Arc::new(Shared {
            give,
            every,
            lasts,
            began: Instant::now(),
            until: AtomicU64::new(0),
            thread: OnceLock::new(),
            parked: AtomicBool::new(false),
            closed: AtomicBool::new(false),
            #[cfg(test)]
            asked: AtomicU64::new(0),
            #[cfg(test)]
            given: AtomicU64::new(0),
            #[cfg(test)]
            looks: AtomicU64::new(0),
        }))
    }

    /// There is a reason for the allocator to give back. Two stores and,
    /// where the thread waited, its waking: nothing is asked of the
    /// allocator here, whoever calls.
    pub(crate) fn ask(&self, why: Why) {
        let shared = &self.0;
        match why {
            Why::Ended => shared.until.fetch_max(shared.now() + shared.lasts.as_millis() as u64, SeqCst),
        };
        #[cfg(test)]
        shared.asked.fetch_add(1, SeqCst);
        let thread = shared.thread.get_or_init(|| {
            let shared = shared.clone();
            // A reader that cannot start the thread is as it was without it.
            match std::thread::Builder::new().name("give-back".into()).spawn(move || shared.run()) {
                Ok(started) => started.thread().clone(),
                Err(_) => std::thread::current(),
            }
        });
        if shared.parked.swap(false, SeqCst) {
            thread.unpark();
        }
    }

    /// The reasons there have been.
    #[cfg(test)]
    pub(crate) fn asked(&self) -> u64 {
        self.0.asked.load(SeqCst)
    }
}

impl Drop for Giving {
    fn drop(&mut self) {
        self.0.closed.store(true, SeqCst);
        if let Some(thread) = self.0.thread.get() {
            thread.unpark();
        }
    }
}

impl Shared {
    /// Milliseconds since the reader began, and never 0.
    fn now(&self) -> u64 {
        self.began.elapsed().as_millis() as u64 + 1
    }

    fn run(&self) {
        while !self.closed.load(SeqCst) {
            #[cfg(test)]
            self.looks.fetch_add(1, SeqCst);
            if self.until.load(SeqCst) <= self.now() {
                // No reason is in force: wait for one. One that comes
                // between the look and the wait finds the mark and wakes
                // the thread, or is found by the second look.
                self.parked.store(true, SeqCst);
                if self.until.load(SeqCst) <= self.now() && !self.closed.load(SeqCst) {
                    std::thread::park();
                }
                self.parked.store(false, SeqCst);
                continue;
            }
            std::thread::sleep(self.every);
            self.turn();
        }
    }

    /// One occasion: the allocator hands back what has come due, a few of
    /// its arenas at a time, and does nothing where nothing has.
    fn turn(&self) {
        (self.give)(Give::Due);
        #[cfg(test)]
        self.given.fetch_add(1, SeqCst);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
    use std::time::Duration;

    use siglake::heap::Give;

    use super::{Giving, Why};

    /// Longer than anything here takes on a machine that does it at all:
    /// what waits this long has failed, and the test goes by no other
    /// time.
    const LONG: Duration = Duration::from_secs(60);

    /// Until `so` is.
    fn until(what: &str, so: impl Fn() -> bool) {
        let waited = std::time::Instant::now();
        while !so() {
            assert!(waited.elapsed() < LONG, "{what}");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// The allocator is given its occasion for a time after a reason and
    /// not otherwise, is asked for what has come due and never for all,
    /// and is given it again after a later reason.
    ///
    /// The reason holds for an hour here, so that the thread has it in
    /// force however long a machine with much else to do keeps it from
    /// its turns, and the test ends it: it sets the time the reason holds
    /// until to the time it is, as the hour's passing would have, and
    /// waits for the thread to say that it rests.
    ///
    /// At rest the thread waits and does not turn: it has looked for a
    /// reason no more than a few times in a twentieth of a second (a wait
    /// may end with nothing to end it, and the thread then looks and waits
    /// again). And when the reader has gone the thread ends: it lets go of
    /// what it shared with the reader, which is the last thing it does.
    ///
    /// What is not held here: how long an occasion takes, since the
    /// allocator is not asked (the test counts what it would have been
    /// asked for); that the occasions come as often as they are to, only
    /// that they come no oftener (that the wait between them is the one
    /// the thread was told is the next test's); and the two floors are
    /// floors, which a thread kept from its processor for the twentieth
    /// of a second would pass whatever it does at rest. What the reader's
    /// own thread is told to ask, how often and for how long is the last
    /// test's, and what the allocator does when it is asked for what is
    /// due is the allocator's own (`siglake::heap`).
    #[test]
    fn the_allocator_is_given_its_occasion_for_a_time_after_a_reason_and_is_asked_for_what_is_due() {
        static DUE: AtomicU64 = AtomicU64::new(0);
        static ALL: AtomicU64 = AtomicU64::new(0);
        fn give(give: Give) -> (u64, u64) {
            match give {
                Give::Due => DUE.fetch_add(1, SeqCst),
                Give::All => ALL.fetch_add(1, SeqCst),
            };
            (0, 0)
        }
        const EVERY: Duration = Duration::from_millis(2);
        const HOUR: u64 = 3_600_000;
        let giving = Giving::every(give, EVERY, Duration::from_millis(HOUR));
        let shared = giving.0.clone();
        // No reason yet: there is no thread to give anything.
        assert!(shared.thread.get().is_none() && DUE.load(SeqCst) == 0, "given with no reason");
        for round in 1..=2 {
            let (before, began, from) = (DUE.load(SeqCst), std::time::Instant::now(), shared.now());
            giving.ask(Why::Ended);
            assert_eq!(giving.asked(), round);
            // It holds for the hour from when it was given.
            let holds = shared.until.load(SeqCst);
            assert!(from + HOUR <= holds && holds <= shared.now() + HOUR, "a reason given at {from} holds until {holds}");
            // While the reason is in force, and for what has come due.
            until("the allocator was not given its occasion", || {
                assert_eq!(ALL.load(SeqCst), 0, "asked for more than had come due");
                DUE.load(SeqCst) >= before + 3
            });
            // And no longer: the hour is over, and the thread waits for the next reason.
            shared.until.store(shared.now(), SeqCst);
            until("the thread did not rest with no reason in force", || shared.parked.load(SeqCst));
            let (after, looks) = (DUE.load(SeqCst), shared.looks.load(SeqCst));
            // No oftener than it is to: each occasion comes after a wait of its own.
            let most = began.elapsed().as_millis() as u64 / EVERY.as_millis() as u64 + 1;
            assert!(after - before <= most, "{} occasions where {most} were the most there was time for", after - before);
            // A floor that a thread at rest always meets: nothing is asked to be done within this time.
            std::thread::sleep(Duration::from_millis(50));
            assert_eq!(DUE.load(SeqCst), after, "given with no reason in force");
            let looked = shared.looks.load(SeqCst) - looks;
            assert!(looked <= 8, "at rest the thread looked for a reason {looked} times in a twentieth of a second");
        }
        assert_eq!(ALL.load(SeqCst), 0, "asked for more than had come due");
        assert_eq!(shared.given.load(SeqCst), DUE.load(SeqCst));
        // The reader gone, its thread ends, and holds nothing of the reader's then.
        drop(giving);
        until("the thread did not end when the reader had gone", || std::sync::Arc::strong_count(&shared) == 1);
        assert_eq!(shared.given.load(SeqCst), DUE.load(SeqCst));
    }

    /// Between its occasions the thread waits the time it was told, and
    /// no time written out where it waits. Of two threads with a reason
    /// in force, one told a millisecond and one told half a second, the
    /// second has had fewer than half the occasions of the first when the
    /// first has had twenty: with one time for both they would be about
    /// even. That goes by no clock but the two threads' own, which a
    /// machine with much else to do slows alike.
    ///
    /// What is not held: that the wait is not the time it was told many
    /// times over. Only a floor on the occasions in a time would show
    /// that, and a machine with much else to do misses such a floor.
    #[test]
    fn between_its_occasions_the_thread_waits_the_time_it_was_told() {
        fn give(_: Give) -> (u64, u64) {
            (0, 0)
        }
        let hour = Duration::from_secs(3600);
        let (quick, slow) = (Giving::every(give, Duration::from_millis(1), hour), Giving::every(give, Duration::from_millis(500), hour));
        slow.ask(Why::Ended);
        quick.ask(Why::Ended);
        until("the thread told a millisecond did not have twenty occasions", || quick.0.given.load(SeqCst) >= 20);
        let (quick, slow) = (quick.0.given.load(SeqCst), slow.0.given.load(SeqCst));
        assert!(slow * 2 < quick, "the thread told half a second had {slow} occasions while the one told a millisecond had {quick}");
    }

    /// The reader's own thread is told to ask the allocator itself, by
    /// the one way it is asked ([`siglake::heap::collect`], which the
    /// asking of a reader past its mark goes through as well, one thread
    /// at a time), every hundredth of a second for three seconds after a
    /// reason: what the documents say of it (`docs/running.md`, what a
    /// reader holds). And there is no thread until there is a reason.
    ///
    /// What this holds is the function and the two times the thread is
    /// given. That it waits the time it is given is the test's above, and
    /// that its occasions come no oftener the first's: so the rate is a
    /// hundred a second at the most, and no test holds that it is no
    /// less.
    #[test]
    fn the_readers_own_thread_asks_the_allocator_itself_a_hundred_times_a_second_for_three_seconds() {
        let giving = Giving::new();
        let shared = &giving.0;
        assert!(std::ptr::fn_addr_eq(shared.give, siglake::heap::collect as fn(Give) -> (u64, u64)), "the reader's thread asks something other than the allocator");
        assert_eq!((shared.every, shared.lasts), (super::EVERY, super::FOR));
        assert_eq!((super::EVERY, super::FOR), (Duration::from_millis(10), Duration::from_secs(3)));
        assert!(shared.thread.get().is_none(), "a thread with no reason");
    }
}
