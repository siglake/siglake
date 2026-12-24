//! What the reader has left, asked before much is made in one step.
//!
//! What questions hold is counted ([`crate::held`]) and what the process holds
//! is watched ([`crate::given_up`]), and neither stops a step in the middle.
//! A step that makes gigabytes between two looks has the system end the
//! reader, with every question it is answering.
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

use std::sync::atomic::{AtomicU64, Ordering::Relaxed, Ordering::SeqCst};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use datafusion::common::{DataFusionError, Result};

/// Less than this is not asked for: sixteen threads that each make so much
/// are far from what is kept free beyond the mark.
pub(crate) const LEAST: u64 = 16 << 20;

/// No more often than this is the allocator asked for what was freed.
const EVERY: Duration = Duration::from_millis(100);

/// What a reader has left: one for all its questions.
#[derive(Debug)]
pub(crate) struct Left {
    /// The bytes the process may hold (0: nothing is refused), what reads
    /// what it does, and what has the allocator give back what was freed.
    full: u64,
    read: fn() -> u64,
    give: fn(),
    /// The bytes a step is to make of the rows it is given at one time.
    batch: u64,
    /// Promised, and not seen to be made or let go of.
    promised: AtomicU64,
    /// When the allocator was asked last.
    given: Mutex<Option<Instant>>,
    refused: AtomicU64,
}

impl Left {
    pub(crate) fn of(full: u64, batch: u64, read: fn() -> u64, give: fn()) -> Arc<Left> {
        Arc::new(Left { full, read, give, batch, promised: AtomicU64::new(0), given: Mutex::new(None), refused: AtomicU64::new(0) })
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
        let mut room = Room { left: self.clone(), bytes: 0, looked: 0 };
        room.more(what, bytes)?;
        Ok(room)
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

/// Why a step was refused what it was about to make: there is not that much
/// left, and the question is given up for memory (507). It is no refusal of the
/// count's (`ResourcesExhausted`), for which a grouping makes room by handing on
/// all it holds a second time.
#[derive(Debug, Clone)]
pub(crate) struct Refused(String);

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Refused {}

/// Room that was asked for and given: taken back when it is let go of.
#[derive(Debug)]
pub(crate) struct Room {
    left: Arc<Left>,
    bytes: u64,
    /// So many when it was last seen whether they are there.
    looked: u64,
}

impl Room {
    /// `bytes` more of it.
    pub(crate) fn more(&mut self, what: &str, bytes: u64) -> Result<()> {
        if self.left.full == 0 || bytes == 0 {
            return Ok(());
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
            return Ok(());
        }
        self.looked = self.bytes;
        self.left.fits(promised).map_err(|held| {
            self.left.refused.fetch_add(1, Relaxed);
            self.less(bytes);
            DataFusionError::External(Box::new(Refused(format!(
                "{what} was to make {} MiB at one time, and the reader has not so much memory left: ask for fewer rows, or for less of each{}the reader holds {} MiB, has promised {} MiB, and may hold {} MiB",
                bytes.div_ceil(1 << 20),
                crate::held::OF_ALL,
                held >> 20,
                promised.saturating_sub(bytes) >> 20,
                self.left.full >> 20
            ))))
        })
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
    }
}

#[cfg(test)]
mod tests {
    use super::*;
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
        let left = Left::of(1000 * MIB, 32 * MIB, || HELD.load(SeqCst), give);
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
        Left::of(0, 32 * MIB, || u64::MAX, || {}).room("a text", u64::MAX).unwrap();
    }
}
