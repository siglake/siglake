//! What the reader has left, asked before much is made in one step.
//!
//! What questions hold is counted ([`crate::held`]) and what the process holds
//! is watched ([`crate::given_up`]), and neither stops a step in the middle.
//! A step that makes gigabytes between two looks has the system end the
//! reader, with every question it is answering: `range(0, 2000000000)` is one
//! list of 16 GB, and was made in a second.
//!
//! But some steps know how much they are about to make. So they ask first
//! ([`Left::room`]), and are refused where the process would be past its mark
//! with it ([`crate::held::full_for`]). They ask by what the process holds as
//! it is read then, with what others have been promised and may not have made
//! yet, and not by what is counted: most of what such a step has in hand no
//! count knows of, and a value one step makes the next one counts.
//!
//! What was promised is taken back once it is made or let go of ([`Room`]):
//! from then on the process is seen to hold it.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed, Ordering::SeqCst};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use datafusion::common::tree_node::Transformed;
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::LogicalPlan;
use datafusion::optimizer::{OptimizerConfig, OptimizerRule};

/// Less than this is not asked for: sixteen threads that each make so much
/// are far from what is kept free beyond the mark.
pub(crate) const LEAST: u64 = 16 << 20;

/// The part of the memory a reader may count on that one value is to be of at
/// the most unless the reader is told otherwise ([`longest_for`]).
pub const LONGEST: u64 = 5;

/// The most bytes that a function may be asked to make one value of, as the
/// reader is told in MiB, where 0 is no most; told nothing, one part in
/// [`LONGEST`] of the memory it may count on, and no most where that could not
/// be read. A value is held two or three times over before it is an answer.
pub fn longest_for(told_mib: Option<u64>, may_count_on: u64) -> u64 {
    match told_mib {
        Some(mib) => mib.saturating_mul(1 << 20),
        None => may_count_on / LONGEST,
    }
}

/// No more often than this is the allocator asked for what was freed.
const EVERY: Duration = Duration::from_millis(100);

/// So long is a turn waited for at the most ([`Left::room_in_turn`]).
const IN_TURN: Duration = Duration::from_secs(5);

/// What a reader has left: one for all its questions.
#[derive(Debug)]
pub(crate) struct Left {
    /// The bytes the process may hold (0: nothing is refused), what reads
    /// what it does, and what has the allocator give back what was freed.
    full: u64,
    read: fn() -> u64,
    give: fn(),
    /// The most bytes one value may be of (0: any).
    longest: u64,
    /// The bytes a step is to make of the rows it is given at one time.
    batch: u64,
    /// Promised, and not seen to be made or let go of.
    promised: AtomicU64,
    /// When the allocator was asked last.
    given: Mutex<Option<Instant>>,
    refused: AtomicU64,
    /// The steps that have room in turn, and what is told when one is done.
    in_turn: AtomicUsize,
    done: tokio::sync::Notify,
    /// Held by the one of them that looks whether there is room.
    looks: Mutex<()>,
}

impl Left {
    pub(crate) fn of(full: u64, longest: u64, batch: u64, read: fn() -> u64, give: fn()) -> Arc<Left> {
        Arc::new(Left { full, read, give, longest, batch, promised: AtomicU64::new(0), given: Mutex::new(None), refused: AtomicU64::new(0), in_turn: AtomicUsize::new(0), done: tokio::sync::Notify::new(), looks: Mutex::new(()) })
    }

    /// The most bytes one value may be of; 0: any.
    pub(crate) fn longest(&self) -> u64 {
        self.longest
    }

    /// The bytes that a step of so many `streams` is to make of the rows it is
    /// given at one time. Each stream may have one batch in the making and one
    /// that waits for whoever is to have it: all of them together are to be an
    /// eighth of the mark.
    pub(crate) fn batch(&self, streams: usize) -> u64 {
        match self.full {
            0 => self.batch,
            full => self.batch.min((full / 16 / streams.max(1) as u64).max(1 << 20)),
        }
    }

    #[cfg(test)]
    pub(crate) fn promised(&self) -> u64 {
        self.promised.load(SeqCst)
    }

    /// Times a step was refused what it was about to make.
    pub(crate) fn refused(&self) -> u64 {
        self.refused.load(Relaxed)
    }

    /// Room for `bytes` that `what` is about to make, for as long as what is
    /// given is held. A question that is over is given none.
    pub(crate) fn room(self: &Arc<Self>, what: &str, bytes: u64) -> Result<Room> {
        let mut room = Room { left: self.clone(), bytes: 0, looked: 0, in_turn: 0 };
        room.more(what, bytes)?;
        Ok(room)
    }

    /// Room as [`Left::room`] gives it to a step that is one of several alike.
    /// Where there is none beside what others of them were promised, it is waited
    /// for until those have made theirs: that takes them milliseconds, and what
    /// they were promised was the most it could be. One looks at a time, for what is
    /// asked counts as promised while it is looked whether it is there, and so many
    /// that look together would each find the others' in the way. It is refused
    /// where none of them is at it, or [`IN_TURN`] is over.
    pub(crate) async fn room_in_turn(self: &Arc<Self>, what: &str, bytes: u64) -> Result<Room> {
        let began = Instant::now();
        loop {
            // It is told of whoever is done from before the look on.
            let done = self.done.notified();
            let mut room = Room { left: self.clone(), bytes: 0, looked: 0, in_turn: 0 };
            let (tried, others) = {
                // Not held while it waits: whoever had it next might wait for a thread to run on.
                let _looks = self.looks.lock().unwrap_or_else(PoisonError::into_inner);
                // How many have room, from before the look on: one that is done in the middle of
                // it was in its way, and is no longer there to be counted after it.
                let others = self.in_turn.load(SeqCst);
                let tried = room.tried(bytes)?;
                if tried.is_ok() {
                    room.in_turn = 1;
                    self.in_turn.fetch_add(1, SeqCst);
                }
                (tried, others)
            };
            match tried {
                Ok(()) => return Ok(room),
                Err(_) if others > 0 && began.elapsed() < IN_TURN => {
                    let _ = tokio::time::timeout(Duration::from_millis(5), done).await;
                }
                Err((held, promised)) => return Err(self.refuses(what, bytes, held, promised)),
            }
        }
    }

    fn refuses(&self, what: &str, bytes: u64, held: u64, promised: u64) -> DataFusionError {
        self.refused.fetch_add(1, Relaxed);
        DataFusionError::External(Box::new(Refused::Memory(format!(
            "{what} was to make {} MiB at one time, and the reader has not so much memory left: ask for fewer rows, or for less of each{}the reader holds {} MiB, has promised {} MiB, and may hold {} MiB",
            bytes.div_ceil(1 << 20),
            crate::held::OF_ALL,
            held >> 20,
            promised >> 20,
            self.full >> 20
        ))))
    }

    /// Whether `bytes` more are there beside what is held and promised, with
    /// nothing promised for them.
    pub(crate) fn has(&self, bytes: u64) -> bool {
        self.full == 0 || (self.read)().saturating_add(self.promised.load(SeqCst)).saturating_add(bytes) <= self.full
    }

    /// Whether `promised` bytes are there beside what the process holds. Where
    /// they are not, what was freed may be the allocator's still, which is
    /// asked for it.
    fn fits(&self, promised: u64) -> std::result::Result<(), u64> {
        let left = || match (self.read)() {
            held if held.saturating_add(promised) <= self.full => Ok(()),
            held => Err(held),
        };
        if left().is_ok() {
            return Ok(());
        }
        let mut given = self.given.lock().unwrap_or_else(PoisonError::into_inner);
        // It may have been asked while this waited for whoever did.
        if left().is_err() && given.is_none_or(|at| at.elapsed() >= EVERY) {
            (self.give)();
            *given = Some(Instant::now());
        }
        left()
    }
}

/// Why a step was refused what it was about to make. It is no refusal of the
/// count's (`ResourcesExhausted`), for which a grouping makes room by handing on
/// all it holds a second time.
#[derive(Debug, Clone)]
pub(crate) enum Refused {
    /// There is not that much left: the question is given up for memory (507).
    Memory(String),
    /// No question may ask for it: the asker's (400).
    Question(String),
}

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let (Refused::Memory(why) | Refused::Question(why)) = self;
        f.write_str(why)
    }
}

impl std::error::Error for Refused {}

/// Asks, between one step of a plan's making and the next, whether the
/// question is still to be answered. The making works out what is of nothing
/// but constants, goes on where that fails, and holds each step's own: a
/// question that there is no room for, or that was given up, ends here.
#[derive(Debug)]
pub(crate) struct StillAsked;

impl StillAsked {
    /// `rules`, with this after each.
    pub(crate) fn between(rules: Vec<Arc<dyn OptimizerRule + Send + Sync>>) -> Vec<Arc<dyn OptimizerRule + Send + Sync>> {
        rules.into_iter().flat_map(|rule| [rule, Arc::new(StillAsked)]).collect()
    }
}

impl OptimizerRule for StillAsked {
    fn name(&self) -> &str {
        "still_asked"
    }

    fn rewrite(&self, plan: LogicalPlan, _config: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
        let Some(question) = crate::whose::here() else { return Ok(Transformed::no(plan)) };
        match question.refused() {
            Some(why) => Err(DataFusionError::External(Box::new(why.clone()))),
            None if question.is_over() => Err(DataFusionError::External(Box::new(crate::held::LetGo))),
            None => Ok(Transformed::no(plan)),
        }
    }
}

/// Room that was asked for and given: taken back when it is let go of.
#[derive(Debug)]
pub(crate) struct Room {
    left: Arc<Left>,
    bytes: u64,
    /// So many when it was last seen whether they are there.
    looked: u64,
    /// 1 where others may be waiting for it to be taken back.
    in_turn: usize,
}

impl Room {
    /// `bytes` more of it.
    pub(crate) fn more(&mut self, what: &str, bytes: u64) -> Result<()> {
        self.tried(bytes)?.map_err(|(held, promised)| self.left.refuses(what, bytes, held, promised))
    }

    /// `bytes` more of it; or what the process holds, and what others were
    /// promised, where there is not so much beside those.
    fn tried(&mut self, bytes: u64) -> Result<std::result::Result<(), (u64, u64)>> {
        if self.left.full == 0 || bytes == 0 {
            return Ok(Ok(()));
        }
        if crate::whose::is_over() {
            return Err(DataFusionError::External(Box::new(crate::held::LetGo)));
        }
        // More than there could be is as good as any more than that.
        let bytes = bytes.min(1 << 50);
        // Counted before the look, so that two who ask at once both see it.
        let promised = self.left.promised.fetch_add(bytes, SeqCst).saturating_add(bytes);
        self.bytes += bytes;
        // What is little is given, and counted, for it adds up.
        if self.bytes < self.looked + LEAST {
            return Ok(Ok(()));
        }
        self.looked = self.bytes;
        Ok(self.left.fits(promised).map_err(|held| {
            self.less(bytes);
            (held, promised.saturating_sub(bytes))
        }))
    }

    /// `bytes` of it are seen to be held by now, or are not needed.
    pub(crate) fn less(&mut self, bytes: u64) {
        let bytes = bytes.min(self.bytes);
        self.bytes -= bytes;
        self.looked = self.looked.min(self.bytes);
        self.left.promised.fetch_sub(bytes, SeqCst);
    }
}

impl Drop for Room {
    fn drop(&mut self) {
        self.less(self.bytes);
        if self.in_turn > 0 {
            self.left.in_turn.fetch_sub(self.in_turn, SeqCst);
            self.left.done.notify_waiters();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::given_up::Question;
    use crate::Unanswered;

    const MIB: u64 = 1 << 20;

    #[test]
    fn what_is_about_to_be_made_is_refused_where_the_reader_would_be_past_its_mark_with_it() {
        static HELD: AtomicU64 = AtomicU64::new(0);
        static GIVEN: AtomicU64 = AtomicU64::new(0);
        fn give() {
            GIVEN.fetch_add(1, SeqCst);
            _ = HELD.try_update(SeqCst, SeqCst, |held| Some(if held == 900 * MIB { 700 * MIB } else { held }));
        }
        let left = Left::of(1000 * MIB, 0, 32 * MIB, || HELD.load(SeqCst), give);
        let said = |room: Result<Room>| match Unanswered::of(room.expect_err("refused")) {
            Unanswered::Memory(said) => said.to_string(),
            why => panic!("{why:?}"),
        };
        HELD.store(400 * MIB, SeqCst);
        let first = left.room("a list", 500 * MIB).unwrap();
        // The first may not have made its own yet.
        let why = said(left.room("a text", 101 * MIB));
        assert_eq!(why, "a text was to make 101 MiB at one time, and the reader has not so much memory left: ask for fewer rows, or for less of each: of every question's, the reader holds 400 MiB, has promised 500 MiB, and may hold 1000 MiB");
        let second = left.room("a text", 100 * MIB).unwrap();
        drop(first);
        assert_eq!((left.promised.load(SeqCst), left.refused()), (100 * MIB, 1));
        // Once it has, the process holds it.
        HELD.store(901 * MIB, SeqCst);
        said(left.room("a text", 16 * MIB));
        drop(second);
        left.room("a text", 99 * MIB).unwrap();
        // The allocator is asked for what was freed, and not again at once.
        assert!(GIVEN.load(SeqCst) >= 1);
        GIVEN.store(1, SeqCst);
        *left.given.lock().unwrap() = Some(Instant::now() + Duration::from_secs(3600));
        HELD.store(900 * MIB, SeqCst);
        said(left.room("a text", 250 * MIB));
        *left.given.lock().unwrap() = None;
        left.room("a text", 250 * MIB).unwrap();
        assert_eq!((GIVEN.load(SeqCst), HELD.load(SeqCst)), (2, 700 * MIB));
        // Little is given whatever is held, and is counted until it is much.
        HELD.store(2000 * MIB, SeqCst);
        let mut little = left.room("a text", 10 * MIB).unwrap();
        assert!(little.more("a text", 10 * MIB).is_err());
        assert_eq!(left.promised.load(SeqCst), 10 * MIB);
        little.less(4 * MIB);
        assert_eq!(left.promised.load(SeqCst), 6 * MIB);
        drop(little);
        assert_eq!(left.promised.load(SeqCst), 0);
        // A reader with no mark refuses nothing.
        Left::of(0, 0, 32 * MIB, || u64::MAX, || {}).room("a text", u64::MAX).unwrap();
    }

    #[tokio::test]
    async fn the_making_of_a_plan_goes_no_further_once_its_question_is_refused_or_given_up() {
        #[derive(Debug)]
        struct Step(Arc<AtomicU64>, fn(&Question));
        impl OptimizerRule for Step {
            fn name(&self) -> &str {
                "a step"
            }
            fn rewrite(&self, plan: LogicalPlan, _config: &dyn OptimizerConfig) -> Result<Transformed<LogicalPlan>> {
                self.0.fetch_add(1, SeqCst);
                crate::whose::here().iter().for_each(|question| self.1(question));
                Ok(Transformed::no(plan))
            }
        }
        let watch = crate::given_up::Watch::new(0, Duration::ZERO, || 0, |_| ());
        for (ends, goes_on) in [((|_| ()) as fn(&Question), true), (|question| question.refuse(Refused::Memory("no room".into())), false), (|question| question.give_up(0, String::new()), false)] {
            let steps = Arc::new(AtomicU64::new(0));
            let rules: Vec<Arc<dyn OptimizerRule + Send + Sync>> = vec![Arc::new(Step(steps.clone(), ends)), Arc::new(Step(steps.clone(), |_| ()))];
            let state = datafusion::execution::SessionStateBuilder::new().with_optimizer_rules(StillAsked::between(rules)).with_default_features().build();
            let frame = datafusion::prelude::SessionContext::new_with_state(state).sql("select 1").await.unwrap();
            let made = crate::whose::done_for(watch.begin(), async { frame.into_optimized_plan() }).await;
            assert_eq!((made.is_ok(), steps.load(SeqCst) >= 2), (goes_on, goes_on));
            assert!(goes_on || steps.load(SeqCst) == 1);
        }
    }

    #[test]
    fn the_most_one_value_may_be_of_is_told_or_a_part_of_the_memory() {
        assert_eq!((longest_for(None, 8 << 30), longest_for(Some(0), 8 << 30), longest_for(Some(3), 8 << 30), longest_for(None, 0)), ((8 << 30) / 5, 0, 3 << 20, 0));
    }

    /// The one step that has room is done just as another looks, after what is
    /// promised was read: there was no room for the other then, and there is now,
    /// and none has room in turn any more that it could wait for.
    #[tokio::test]
    async fn a_step_that_looks_for_room_as_the_one_before_it_is_done_is_not_refused() {
        static BEFORE: Mutex<Option<Room>> = Mutex::new(None);
        // What the process holds is read in the middle of a look.
        fn read() -> u64 {
            drop(BEFORE.lock().unwrap().take());
            0
        }
        let left = Left::of(100 * MIB, 0, 32 * MIB, read, || {});
        for _ in 0..3 {
            let before = left.room_in_turn("a step", 60 * MIB).await.unwrap();
            assert_eq!((left.promised(), left.in_turn.load(SeqCst)), (60 * MIB, 1));
            *BEFORE.lock().unwrap() = Some(before);
            let room = left.room_in_turn("a step", 60 * MIB).await.unwrap();
            assert!(BEFORE.lock().unwrap().is_none());
            assert_eq!((left.promised(), left.in_turn.load(SeqCst)), (60 * MIB, 1));
            drop(room);
            assert_eq!((left.promised(), left.refused(), left.in_turn.load(SeqCst)), (0, 0, 0));
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn steps_that_take_turns_are_refused_only_where_there_is_no_room_for_one_alone() {
        static MOST: AtomicU64 = AtomicU64::new(0);
        static HAVE: AtomicU64 = AtomicU64::new(0);
        let left = Left::of(100 * MIB, 0, 32 * MIB, || 0, || {});
        let steps = (0..16).map(|_| {
            let left = left.clone();
            tokio::spawn(async move {
                for _ in 0..20 {
                    let room = left.room_in_turn("a step", 40 * MIB).await?;
                    MOST.fetch_max(HAVE.fetch_add(1, SeqCst) + 1, SeqCst);
                    tokio::time::sleep(Duration::from_micros(200)).await;
                    HAVE.fetch_sub(1, SeqCst);
                    drop(room);
                }
                Ok::<_, DataFusionError>(())
            })
        });
        for step in steps.collect::<Vec<_>>() {
            step.await.unwrap().unwrap();
        }
        assert_eq!((MOST.load(SeqCst), left.promised(), left.refused(), left.in_turn.load(SeqCst)), (2, 0, 0, 0));
        // What is promised for longer than a turn is not waited for.
        let long = left.room("a list", 70 * MIB).unwrap();
        let began = Instant::now();
        assert!(left.room_in_turn("a step", 40 * MIB).await.is_err());
        assert!(began.elapsed() < IN_TURN / 2);
        drop(long);
        assert_eq!((left.promised(), left.refused()), (0, 1));
    }
}
