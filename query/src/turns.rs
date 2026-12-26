//! Questions that wait for the memory that others hold.
//!
//! What questions may hold together has a most, and what the process may hold
//! has a mark, and a question that asks for more past either is refused
//! ([`crate::held`], [`crate::given_up`]). So sixteen heavy questions at once,
//! each of which there is room for, each had a part of what it wanted, and
//! most of them were refused, one after another, for what the others held:
//! some with most of their work done, and at times all.
//!
//! So one that is refused while others hold much waits for them, holding
//! nothing, and is begun again when there is room for as much as it had asked
//! for ([`Turns::wait_for`]). Those that wait stand in a line: the first is
//! begun first, and no other passes it but one that wants little ([`LITTLE`]),
//! which takes no room from it worth the name and would wait for seconds to be
//! answered in milliseconds. What one that was begun again is still to take is
//! kept for it as long as the line is looked at: the next is begun only where
//! there is room beside it.
//!
//! The refusal is what it was where nobody holds much, for the question would
//! be refused again; where as many wait as may; and where the wait is over,
//! which is told. The time is counted from its first refusal, however often it
//! is begun again, and its own time goes on.
//!
//! Only an answer that is sent whole is begun again: rows that were sent
//! cannot be taken back.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::Duration;

use tokio::time::Instant;

use crate::held::Own;

/// How long one may wait, unless the reader is told. One that waits is none of
/// those answered at once ([`crate::lanes::ASIDE`]).
pub const LONGEST: Duration = Duration::from_secs(10);

/// How often the first in line looks whether there is room.
const LOOK: Duration = Duration::from_millis(10);

/// The part of what there is that other questions are to hold for one to wait
/// for them: they hold less, and it would be refused again.
const MUCH: u64 = 8;

/// The part of what there is that a question wants no more than to pass those
/// that wait for more.
const LITTLE: u64 = 64;

/// Of each of the two that are counted: what questions count, and what the
/// process takes.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub(crate) struct Holds {
    pub(crate) counted: u64,
    pub(crate) taken: u64,
}

impl Holds {
    /// What a question is to have room for that had this and was refused more:
    /// it is not all that it needs.
    pub(crate) fn and_more(self) -> Holds {
        Holds { counted: self.counted.saturating_add(self.counted / 4), taken: self.taken.saturating_add(self.taken / 4) }
    }

    /// And no less than `before`: one that is refused again is to have more
    /// than it had room for.
    pub(crate) fn at_least(self, before: Holds) -> Holds {
        Holds { counted: self.counted.max(before.counted), taken: self.taken.max(before.taken) }
    }
}

/// What a reader has of each (0: there is no most), and what is held of it now.
pub(crate) struct Has {
    pub(crate) most: Holds,
    pub(crate) held: Box<dyn Fn() -> Holds + Send + Sync>,
}

/// The line of a reader's questions that wait for memory.
pub(crate) struct Turns {
    most: usize,
    longest: Duration,
    has: Has,
    line: Mutex<Line>,
    waited: AtomicU64,
    begun: AtomicU64,
}

#[derive(Default)]
struct Line {
    next: u64,
    waiting: VecDeque<u64>,
    /// Those begun again and under way, with what each is to hold.
    begun: Vec<(Weak<Own>, Holds)>,
}

/// `why` a question was refused, with how long it had waited: for its asker,
/// and so before what is said of every question's.
pub(crate) fn waited(why: anyhow::Error, waited: Duration, again: usize) -> anyhow::Error {
    let why = why.to_string();
    let (own, all) = why.split_once(crate::held::OF_ALL).map_or((why.as_str(), String::new()), |(own, all)| (own, format!("{}{all}", crate::held::OF_ALL)));
    let begun = if again > 0 { format!(", and was begun again {again} times") } else { String::new() };
    anyhow::Error::msg(format!("{own}, after the question had waited {} ms for memory that others hold{begun}{all}", waited.as_millis()))
}

/// A question's place in the line, given up when it is let go of.
struct Place<'a>(&'a Turns, u64);

impl Drop for Place<'_> {
    fn drop(&mut self) {
        self.0.line().waiting.retain(|waits| *waits != self.1);
    }
}

impl Turns {
    pub(crate) fn of(most: usize, longest: Duration, has: Has) -> Turns {
        Turns { most, longest, has, line: Mutex::default(), waited: AtomicU64::new(0), begun: AtomicU64::new(0) }
    }

    fn line(&self) -> MutexGuard<'_, Line> {
        self.line.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// How many wait now, how many have since the reader started, and how
    /// often one was begun again.
    pub(crate) fn counted(&self) -> (usize, u64, u64) {
        (self.line().waiting.len(), self.waited.load(Relaxed), self.begun.load(Relaxed))
    }

    /// Whether what other questions hold is worth a wait.
    pub(crate) fn is_much(&self, others: Holds) -> bool {
        let much = |held: u64, most: u64| most > 0 && held >= most / MUCH;
        self.most > 0 && !self.longest.is_zero() && (much(others.counted, self.has.most.counted) || much(others.taken, self.has.most.taken))
    }

    /// Whether a question that `had` this waits for no other's turn.
    fn is_little(&self, had: Holds) -> bool {
        let little = |had: u64, most: u64| most == 0 || had <= most / LITTLE;
        little(had.counted, self.has.most.counted) && little(had.taken, self.has.most.taken)
    }

    /// Whether there is room for `wants` beside what is held and what those
    /// that were begun again are still to take. One that wants more than there
    /// is begins when it is alone.
    fn is_room(&self, line: &mut Line, had: Holds, others: u64) -> Option<Holds> {
        let (most, held) = (self.has.most, (self.has.held)());
        let to_take = |of: fn(&Holds) -> u64| line.begun.iter().map(|(own, wants)| of(wants).saturating_sub(own.upgrade().map_or(0, |own| own.held() as u64))).sum::<u64>();
        let (counted, taken) = (held.counted + to_take(|wants| wants.counted), held.taken + to_take(|wants| wants.taken));
        let wants = had.and_more();
        let fits = |held: u64, wants: u64, most: u64| most == 0 || held.saturating_add(wants) <= most;
        // What the process holds that no question does is there whoever waits.
        let alone = !line.begun.iter().any(|(own, _)| own.strong_count() > 0) && !self.is_much(Holds { counted: held.counted, taken: others });
        (alone || fits(counted, wants.counted, most.counted) && fits(taken, wants.taken, most.taken)).then_some(wants)
    }

    /// Wait until there is room for a question that was refused as it held
    /// `had`, that was refused `first`, and that is to be begun again with
    /// `own` as its count; `others` is what other questions take of the
    /// process's memory. Whether there is: there is not where the line is full,
    /// or its time, or `until`, is over.
    pub(crate) async fn wait_for(&self, had: Holds, first: Instant, until: Option<Instant>, own: &Arc<Own>, others: &(dyn Fn() -> u64 + Send + Sync)) -> bool {
        let place = {
            let mut line = self.line();
            if line.waiting.len() >= self.most {
                return false;
            }
            line.next += 1;
            let number = line.next;
            line.waiting.push_back(number);
            Place(self, number)
        };
        self.waited.fetch_add(1, Relaxed);
        let _aside = crate::lanes::Aside::stood();
        let over = until.map_or(first + self.longest, |until| until.min(first + self.longest));
        loop {
            {
                let mut line = self.line();
                line.begun.retain(|(own, _)| own.strong_count() > 0);
                if line.waiting.front() == Some(&place.1) || self.is_little(had) {
                    if let Some(wants) = self.is_room(&mut line, had, others()) {
                        line.begun.push((Arc::downgrade(own), wants));
                        self.begun.fetch_add(1, Relaxed);
                        return true;
                    }
                }
            }
            let now = Instant::now();
            if now >= over {
                return false;
            }
            tokio::time::sleep_until(over.min(now + LOOK)).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::held::Mine;
    use datafusion::execution::memory_pool::{MemoryConsumer, UnboundedMemoryPool};
    use std::sync::atomic::Ordering::SeqCst;

    /// A line of a reader whose questions may count 1,000 together and whose
    /// process may take 2,000; and what is counted and taken of it.
    fn turns(most: usize, longest: u64) -> (Arc<Turns>, Arc<[AtomicU64; 2]>) {
        let held: Arc<[AtomicU64; 2]> = Arc::default();
        let read = held.clone();
        let has = Has { most: Holds { counted: 1000, taken: 2000 }, held: Box::new(move || Holds { counted: read[0].load(SeqCst), taken: read[1].load(SeqCst) }) };
        (Arc::new(Turns::of(most, Duration::from_millis(longest), has)), held)
    }

    fn mine() -> Mine {
        Mine::of(Arc::new(UnboundedMemoryPool::default()), &Default::default(), Default::default())
    }

    const HAD: Holds = Holds { counted: 400, taken: 400 };

    #[tokio::test(start_paused = true)]
    async fn a_question_waits_for_as_much_as_it_had_and_a_quarter_more_and_in_its_turn() {
        let (turns, held) = turns(2, 1000);
        let took = |held: &Arc<[AtomicU64; 2]>| {
            let held = held.clone();
            move || held[1].load(SeqCst)
        };
        held[0].store(501, SeqCst);
        held[1].store(501, SeqCst);
        let (first, second, first_of_none) = (mine(), mine(), mine().own());
        let ask = |mine: &Mine| {
            let (turns, own, others) = (turns.clone(), mine.own(), took(&held));
            tokio::spawn(async move { turns.wait_for(HAD, Instant::now(), None, &own, &others).await })
        };
        let one = ask(&first);
        tokio::time::sleep(Duration::from_millis(15)).await;
        let other = ask(&second);
        tokio::time::sleep(Duration::from_millis(15)).await;
        assert_eq!(turns.counted(), (2, 2, 0));
        // As many wait as may.
        assert!(!turns.wait_for(HAD, Instant::now(), None, &mine().own(), &took(&held)).await);
        // One more than there may be: 501 are counted, and it is to have 500.
        assert!(!one.is_finished());
        held[0].store(500, SeqCst);
        assert!(one.await.unwrap());
        // The next has room only once the first has taken what it is to have, or has ended.
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(turns.counted(), (1, 2, 1));
        let step = MemoryConsumer::new("a step").register(&first.env().memory_pool);
        step.grow(500);
        held[0].store(499, SeqCst);
        assert!(other.await.unwrap());
        assert_eq!(turns.counted(), (0, 2, 2));
        drop((step, first));
        // What the process takes is waited for as well, and no longer than is said.
        held[0].store(0, SeqCst);
        held[1].store(1100, SeqCst);
        let began = Instant::now();
        assert!(!turns.wait_for(HAD, began, None, &mine().own(), &took(&held)).await);
        assert_eq!(began.elapsed().as_millis(), 1000);
        // From when it was refused first, and within its own time.
        assert!(!turns.wait_for(HAD, began, None, &mine().own(), &took(&held)).await);
        assert!(!turns.wait_for(HAD, Instant::now(), Some(Instant::now() + Duration::from_millis(100)), &mine().own(), &took(&held)).await);
        assert_eq!(began.elapsed().as_millis(), 1100);
        // What the process holds that is no question's is not waited for, once none that was begun again is under way.
        assert!(!turns.wait_for(HAD, Instant::now(), None, &mine().own(), &|| 0).await);
        drop(second);
        assert!(turns.wait_for(HAD, Instant::now(), None, &mine().own(), &|| 0).await);
        // One that wants little waits for room and not for its turn, and one that wants a little more does.
        held[1].store(1990, SeqCst);
        let large = ask(&mine());
        tokio::time::sleep(Duration::from_millis(15)).await;
        let of = |counted: u64, taken: u64| turns.wait_for(Holds { counted, taken }, Instant::now(), Some(Instant::now() + Duration::from_millis(100)), &first_of_none, &|| 1990);
        assert!(!of(15, 31).await);
        held[1].store(1900, SeqCst);
        assert!(of(15, 31).await && !of(16, 31).await && !of(15, 32).await && !large.is_finished());
        large.abort();
        assert!(large.await.is_err());
        // One whose asker goes leaves the line.
        held[1].store(1501, SeqCst);
        let gone = ask(&mine());
        tokio::time::sleep(Duration::from_millis(15)).await;
        assert_eq!(turns.counted().0, 1);
        gone.abort();
        assert!(gone.await.is_err());
        assert_eq!(turns.counted().0, 0);
    }

    #[test]
    fn a_question_waits_only_where_others_hold_much_and_the_reader_is_told_to() {
        let holds = |counted: u64, taken: u64| Holds { counted, taken };
        let (told, _) = turns(1, 1000);
        assert_eq!([holds(124, 249), holds(125, 0), holds(0, 250)].map(|others| told.is_much(others)), [false, true, true]);
        // Each time it is refused it is to have more than it had room for.
        assert_eq!((HAD.and_more(), holds(300, 900).at_least(HAD.and_more())), (holds(500, 500), holds(500, 900)));
        assert!(!turns(0, 1000).0.is_much(HAD) && !turns(1, 0).0.is_much(HAD));
    }
}
