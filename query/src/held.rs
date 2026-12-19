//! What the questions under way hold together for what they work with: the
//! groups they count, the rows they sort or join. A reader gives them a most
//! (see [`most_for`]) and remembers the most they have held, so that the
//! most can be set from what questions are seen to need.

use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::Arc;

use datafusion::common::{DataFusionError, Result};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation};

/// The share of the memory a reader may count on that its questions may
/// hold together unless it is told otherwise: one part in this many. The
/// rest is for what it keeps between questions (2.3 GB by default), for
/// what is being read of the tables' files and for the answers being sent,
/// none of which is counted here.
pub const SHARE: u64 = 2;

/// How many questions a reader answers at once unless it is told
/// otherwise, for each thread it answers with. Measured on 16 processors
/// with a benchmark's questions asked without pause by 1 to 128 askers:
/// the answers a second stop rising at about one question a processor,
/// hold to four a processor, and fall past that while every answer waits
/// longer. One more than this is told to come back (503).
pub const AT_ONCE_A_THREAD: u64 = 4;

/// The most questions answered at once: what the reader was told, where 0
/// is no most; told nothing, [`AT_ONCE_A_THREAD`] for each of `threads`.
pub fn at_once_for(told: Option<u64>, threads: usize) -> Option<u64> {
    match told {
        Some(0) => None,
        Some(most) => Some(most),
        None => Some(AT_ONCE_A_THREAD * threads.max(1) as u64),
    }
}

/// The bytes the questions under way may hold together: what the reader
/// was told in MiB, where 0 is no most; told nothing, one part in
/// [`SHARE`] of the memory it may count on beyond the `kept` bytes it keeps
/// between questions, and no most where that could not be read.
pub fn most_for(told_mib: Option<usize>, may_count_on: u64, kept: u64) -> usize {
    match told_mib {
        Some(mib) => mib << 20,
        // Never less than a quarter of it, where the reader was told to
        // keep nearly all it has.
        None => usize::try_from((may_count_on.saturating_sub(kept) / SHARE).max(may_count_on / (2 * SHARE))).unwrap_or(usize::MAX),
    }
}

/// The share of the memory a reader may count on, beyond what it keeps
/// between questions, that its scans may hold of the row groups they are
/// reading unless it is told otherwise: one part in this many, half of
/// what the questions are counted to hold. A quarter is left for what
/// neither counts: the answers being sent, what the allocator has not
/// given back.
pub const SCANS_SHARE: u64 = 4;

/// The bytes the scans may hold together of the row groups they are
/// reading ([`crate::parquet_io::ScanRoom`]): what the reader was told in
/// MiB, where 0 is no bound; told nothing, one part in [`SCANS_SHARE`] of
/// the memory it may count on beyond the `kept` bytes it keeps between
/// questions, never less than an eighth of it, and no bound where that
/// could not be read.
pub fn scans_most_for(told_mib: Option<usize>, may_count_on: u64, kept: u64) -> usize {
    match told_mib {
        Some(mib) => mib << 20,
        None => usize::try_from((may_count_on.saturating_sub(kept) / SCANS_SHARE).max(may_count_on / (2 * SCANS_SHARE))).unwrap_or(usize::MAX),
    }
}

/// The bytes of memory a reader holds past which its scans start no row
/// group while another is being read: what the reader was told in MiB,
/// where 0 is no such mark; told nothing, four fifths of the memory it may
/// count on, and no mark where that could not be read.
pub fn high_for(told_mib: Option<usize>, may_count_on: u64) -> u64 {
    match told_mib {
        Some(mib) => (mib as u64) << 20,
        None => may_count_on / 5 * 4,
    }
}

/// The bytes of memory a reader holds past which no question is counted
/// more for what it works with, and one that asks for more is given up
/// (507, kind `memory`) so that the reader is not ended with every question
/// it has under way: what the reader was told in MiB, where 0 is no such
/// mark; told nothing, fifteen sixteenths of the memory it may count on,
/// and no mark where that could not be read.
pub fn full_for(told_mib: Option<usize>, may_count_on: u64) -> u64 {
    match told_mib {
        Some(mib) => (mib as u64) << 20,
        None => may_count_on / 16 * 15,
    }
}

/// What the process holds, read no more often than every [`Memory::EVERY`]:
/// the reading the rules above go by.
#[derive(Debug)]
pub struct Memory {
    read: fn() -> u64,
    last: std::sync::Mutex<Option<(std::time::Instant, u64)>>,
}

impl Memory {
    /// How long a reading is gone by.
    pub const EVERY: std::time::Duration = std::time::Duration::from_millis(10);

    pub fn read_by(read: fn() -> u64) -> Memory {
        Memory { read, last: std::sync::Mutex::new(None) }
    }

    pub fn now(&self) -> u64 {
        let mut last = self.last.lock().expect("the memory read");
        match *last {
            Some((at, held)) if at.elapsed() < Memory::EVERY => held,
            _ => {
                let held = (self.read)();
                *last = Some((std::time::Instant::now(), held));
                held
            }
        }
    }
}

/// A file's part of an answer would hold more than the questions under way
/// may hold together: the question is given up as one whose groups or
/// sorted rows are too many is (507, kind `memory`).
#[derive(Debug)]
pub struct NoRoom(pub String);

impl std::fmt::Display for NoRoom {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for NoRoom {}

/// Where what a refusal of memory says of the question that asked ends,
/// and what it says of every question's together begins. The second is of
/// every asker's questions, of whatever workspace: an asker whose token is
/// not for every workspace is told the first alone ([`of_its_own`]).
const OF_ALL: &str = ": of every question's, ";

/// What a question is told when the questions under way may hold no more
/// together: what it asked for and for which of its steps, what that step
/// holds, and then the most all may hold and what they hold. Nothing of
/// what the others are or hold each.
fn no_more(most: usize, held: usize, additional: usize, asked_for: &str, own: usize) -> String {
    format!("{additional} more bytes of memory were asked for {asked_for}, which holds {} MiB, and the reader's questions may hold no more together{OF_ALL}they may hold {} MiB and hold {} MiB", own >> 20, most >> 20, held >> 20)
}

/// What a refusal of memory says of the question it is said to, without
/// what it says of every question's.
pub(crate) fn of_its_own(said: &str) -> &str {
    said.split_once(OF_ALL).map_or(said, |(own, _)| own)
}

/// What a question is told of a refusal of memory that was not worded
/// here, when the words it came with list who holds the most.
pub(crate) const NO_MORE: &str = "the questions under way hold as much memory together as they may: this one asked for more";

/// A refusal of memory for the reader's log, in the pool's own words: one
/// a second at most, with how many went unsaid since. A step that is
/// refused more may do with what it has, as one that writes its rows to
/// disk does, and ask again and again: a refusal is not a question given
/// up, and that is said where it is ([`crate::Unanswered`]).
fn logged(refused: &DataFusionError) {
    static LAST: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    static UNSAID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |since| since.as_secs());
    match due(&LAST, now) {
        true => eprintln!("memory was refused a step of a question ({} more refusals went unsaid before this one): {refused}", UNSAID.swap(0, Relaxed)),
        false => {
            UNSAID.fetch_add(1, Relaxed);
        }
    }
}

/// Whether what is said once a second at most is due at `now`, in seconds:
/// it then counts as said.
fn due(last: &std::sync::atomic::AtomicU64, now: u64) -> bool {
    last.swap(now, Relaxed) != now
}

/// Whether `said` lists the operators that hold the most memory, as
/// DataFusion's pool does of a refusal: other askers' among them.
pub(crate) fn names_others(said: &str) -> bool {
    said.contains("top memory consumers")
}

/// A pool that passes everything on to another and remembers the most that
/// one has held at once.
#[derive(Debug)]
pub(crate) struct Watched {
    inner: Arc<dyn MemoryPool>,
    peak: AtomicUsize,
    /// The bytes of memory the process holds past which nothing more is
    /// counted for a question ([`full_for`]; 0: no such mark), and what
    /// reads them.
    full: u64,
    memory: Memory,
    /// Times more was asked for past the mark, and refused.
    refused: AtomicUsize,
}

impl Watched {
    #[cfg(test)]
    pub(crate) fn over(inner: Arc<dyn MemoryPool>) -> Watched {
        Watched::watching(inner, 0, || 0)
    }

    /// The same, giving a question nothing more while `memory` says the
    /// process holds more than `full` bytes. 0: whatever it holds.
    pub(crate) fn watching(inner: Arc<dyn MemoryPool>, full: u64, memory: fn() -> u64) -> Watched {
        Watched { inner, peak: AtomicUsize::new(0), full, memory: Memory::read_by(memory), refused: AtomicUsize::new(0) }
    }

    /// The mark, and how many times more was asked for past it.
    pub(crate) fn full(&self) -> (u64, usize) {
        (self.full, self.refused.load(Relaxed))
    }

    /// The most held at once since the reader started.
    pub(crate) fn peak(&self) -> usize {
        self.peak.load(Relaxed)
    }

    /// The most that may be held; 0 where there is none.
    pub(crate) fn limit(&self) -> usize {
        match self.inner.memory_limit() {
            MemoryLimit::Finite(most) => most,
            _ => 0,
        }
    }

    fn seen(&self) {
        self.peak.fetch_max(self.inner.reserved(), Relaxed);
    }
}

impl std::fmt::Display for Watched {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.inner)
    }
}

impl MemoryPool for Watched {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn register(&self, consumer: &MemoryConsumer) {
        self.inner.register(consumer)
    }

    fn unregister(&self, consumer: &MemoryConsumer) {
        self.inner.unregister(consumer)
    }

    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        self.inner.grow(reservation, additional);
        self.seen();
    }

    fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
        self.inner.shrink(reservation, shrink)
    }

    fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> Result<()> {
        // The last rule: whatever the counts say, a process that holds
        // nearly all it may is given no more by its questions. The one
        // that asks is given up, and what it held is given back.
        if self.full > 0 && additional > 0 {
            let held = self.memory.now();
            if held > self.full {
                self.refused.fetch_add(1, Relaxed);
                return Err(DataFusionError::ResourcesExhausted(format!(
                    "{additional} more bytes of memory were asked for {}, which holds {} MiB, and no question is given more while the reader holds what it does{OF_ALL}the reader holds {} MiB, more than the {} MiB past which none is given more",
                    reservation.consumer().name(),
                    reservation.size() >> 20,
                    held >> 20,
                    self.full >> 20
                )));
            }
        }
        if let Err(refused) = self.inner.try_grow(reservation, additional) {
            // The pool's own words name the operators that hold the most
            // of it and what each works on, whoever's questions they are
            // of ("top memory consumers"): those are for the reader's log.
            // The asker is told in the reader's words, of what its own
            // question asked for.
            logged(&refused);
            return Err(DataFusionError::ResourcesExhausted(no_more(self.limit(), self.inner.reserved(), additional, reservation.consumer().name(), reservation.size())));
        }
        self.seen();
        Ok(())
    }

    fn reserved(&self) -> usize {
        self.inner.reserved()
    }

    fn memory_limit(&self) -> MemoryLimit {
        self.inner.memory_limit()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn told_nothing_a_reader_answers_four_questions_a_thread_at_once() {
        assert_eq!(at_once_for(None, 16), Some(64));
        assert_eq!(at_once_for(None, 0), Some(4));
        assert_eq!(at_once_for(Some(2), 16), Some(2));
        assert_eq!(at_once_for(Some(0), 16), None);
    }

    #[test]
    fn told_nothing_the_questions_may_hold_half_of_what_the_reader_may_count_on() {
        // A container of 8 GiB, and a machine of 61, keeping nothing.
        assert_eq!(most_for(None, 8 << 30, 0), 4 << 30);
        assert_eq!(most_for(None, 65_536_000 * 1024, 0), 32_768_000 * 1024);
        // Half of what is left beside the 2,256 MiB a reader keeps unless told.
        assert_eq!(most_for(None, 8 << 30, 2256 << 20), 2968 << 20);
        // Told to keep nearly all there is, or more: a quarter of it.
        assert_eq!(most_for(None, 8 << 30, 7 << 30), 2 << 30);
        assert_eq!(most_for(None, 2 << 30, 2256 << 20), 512 << 20);
        // What it is told stands, and 0 is no most.
        assert_eq!(most_for(Some(4096), 8 << 30, 2256 << 20), 4 << 30);
        assert_eq!(most_for(Some(0), 8 << 30, 0), 0);
        // Where the memory could not be read there is no most.
        assert_eq!(most_for(None, 0, 2256 << 20), 0);
    }

    #[test]
    fn told_nothing_the_scans_may_hold_a_quarter_of_what_the_reader_may_count_on() {
        // A container of 8 GiB that keeps the 2,256 MiB a reader keeps
        // unless told: half of what the questions may hold.
        assert_eq!(scans_most_for(None, 8 << 30, 2256 << 20), 1484 << 20);
        assert_eq!(scans_most_for(None, 8 << 30, 0), 2 << 30);
        // Told to keep nearly all there is, or more: an eighth of it.
        assert_eq!(scans_most_for(None, 8 << 30, 7 << 30), 1 << 30);
        // What it is told stands, 0 is no bound, and there is none where
        // the memory could not be read.
        assert_eq!(scans_most_for(Some(512), 8 << 30, 2256 << 20), 512 << 20);
        assert_eq!(scans_most_for(Some(0), 8 << 30, 0), 0);
        assert_eq!(scans_most_for(None, 0, 2256 << 20), 0);
        // The mark past which no row group is started while another is
        // read: four fifths of what there is.
        assert_eq!(high_for(None, 10 << 30), 8 << 30);
        assert_eq!((high_for(Some(6000), 8 << 30), high_for(Some(0), 8 << 30), high_for(None, 0)), (6000 << 20, 0, 0));
        // And the one past which a question is given no more: fifteen
        // sixteenths.
        assert_eq!(full_for(None, 8 << 30), 7680 << 20);
        assert_eq!((full_for(Some(7000), 8 << 30), full_for(Some(0), 8 << 30), full_for(None, 0)), (7000 << 20, 0, 0));
    }

    #[test]
    fn a_refusal_of_memory_says_nothing_of_what_other_questions_hold() {
        use datafusion::execution::memory_pool::{GreedyMemoryPool, TrackConsumersPool};
        // The pool a reader with a most is given: DataFusion's, which lists who holds the most when it refuses.
        let inner = TrackConsumersPool::new(GreedyMemoryPool::new(4 << 20), std::num::NonZeroUsize::new(5).expect("five"));
        let pool: Arc<dyn MemoryPool> = Arc::new(Watched::watching(Arc::new(inner), 0, || 0));
        let theirs = MemoryConsumer::new("GroupedHashAggregateStream[0] (max(payroll.salary))").register(&pool);
        theirs.try_grow(3 << 20).expect("within the most");
        let mine = MemoryConsumer::new("ExternalSorter[2]").register(&pool);
        let refused = mine.try_grow(2 << 20).expect_err("more than the most was given");
        assert!(matches!(refused, DataFusionError::ResourcesExhausted(_)), "{refused}");
        let said = refused.to_string();
        assert!(!said.contains("payroll") && !said.contains("GroupedHashAggregateStream") && !names_others(&said), "{said}");
        assert!(said.contains("2097152 more bytes of memory were asked for ExternalSorter[2], which holds 0 MiB") && said.contains("they may hold 4 MiB and hold 3 MiB"), "{said}");
        // What it says of the question that asked says nothing of what all hold, nor of the most they may.
        let own = of_its_own(&said);
        assert!(own.contains("asked for ExternalSorter[2]") && own.ends_with("may hold no more together") && !own.contains("4 MiB") && !own.contains("3 MiB"), "{own}");
        assert_eq!(of_its_own("words of another kind"), "words of another kind");
        // What DataFusion says of the same refusal, which the reader's log has, is what would have been said.
        let plain: Arc<dyn MemoryPool> = Arc::new(TrackConsumersPool::new(GreedyMemoryPool::new(4 << 20), std::num::NonZeroUsize::new(5).expect("five")));
        let theirs = MemoryConsumer::new("GroupedHashAggregateStream[0] (max(payroll.salary))").register(&plain);
        theirs.try_grow(3 << 20).expect("within the most");
        let listed = MemoryConsumer::new("ExternalSorter[2]").register(&plain).try_grow(2 << 20).expect_err("more than the most was given").to_string();
        assert!(names_others(&listed) && listed.contains("payroll"), "{listed}");
    }

    #[test]
    fn refusals_are_logged_once_a_second_at_most() {
        let last = std::sync::atomic::AtomicU64::new(0);
        assert!(due(&last, 1_800_000_000));
        assert!(!due(&last, 1_800_000_000) && !due(&last, 1_800_000_000));
        assert!(due(&last, 1_800_000_001));
        assert!(!due(&last, 1_800_000_001));
    }

    #[test]
    fn a_question_is_given_no_more_while_the_process_holds_nearly_all_it_may() {
        use datafusion::execution::memory_pool::GreedyMemoryPool;
        static HELD: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        fn held() -> u64 {
            HELD.load(Relaxed)
        }
        let watched = Arc::new(Watched::watching(Arc::new(GreedyMemoryPool::new(1000)), 5000, held));
        let pool: Arc<dyn MemoryPool> = watched.clone();
        let one = MemoryConsumer::new("one").register(&pool);
        // Under the mark: as the pool allows.
        HELD.store(4000, Relaxed);
        one.try_grow(300).expect("within the most");
        assert_eq!(watched.full(), (5000, 0));
        // Past it: no more, though the pool has room, and what was held is
        // held still. The reading is taken again once the last has gone by.
        HELD.store(6000, Relaxed);
        std::thread::sleep(Memory::EVERY * 2);
        let refused = one.try_grow(100).expect_err("more was given past the mark");
        assert!(matches!(refused, DataFusionError::ResourcesExhausted(_)), "{refused}");
        assert!(refused.to_string().contains("asked for one"), "{refused}");
        // What the reader holds is of every asker's questions: not among what is said of this one.
        let said = refused.to_string();
        assert!(said.contains("the reader holds") && !of_its_own(&said).contains("MiB, more than") && of_its_own(&said).contains("asked for one"), "{said}");
        assert_eq!((pool.reserved(), watched.full()), (300, (5000, 1)));
        // Nothing asked for is nothing refused, and what is given back is.
        one.try_grow(0).expect("nothing was asked for");
        one.shrink(100);
        assert_eq!((pool.reserved(), watched.full().1), (200, 1));
        // Under it again: more is given.
        HELD.store(4000, Relaxed);
        std::thread::sleep(Memory::EVERY * 2);
        one.try_grow(100).expect("within the most");
        assert_eq!((pool.reserved(), watched.full().1, watched.peak()), (300, 1, 300));
        // With no mark, what the process holds is not asked.
        HELD.store(u64::MAX, Relaxed);
        let unwatched: Arc<dyn MemoryPool> = Arc::new(Watched::over(Arc::new(GreedyMemoryPool::new(1000))));
        MemoryConsumer::new("other").register(&unwatched).try_grow(300).expect("within the most");
    }

    #[test]
    fn the_most_held_at_once_is_remembered_after_it_is_given_back() {
        use datafusion::execution::memory_pool::{GreedyMemoryPool, UnboundedMemoryPool};
        let held = Arc::new(Watched::over(Arc::new(GreedyMemoryPool::new(1000))));
        let pool: Arc<dyn MemoryPool> = held.clone();
        assert_eq!((held.limit(), held.peak()), (1000, 0));
        let one = MemoryConsumer::new("one").register(&pool);
        let other = MemoryConsumer::new("other").register(&pool);
        one.try_grow(300).expect("within the most");
        other.try_grow(400).expect("within the most");
        assert!(other.try_grow(400).is_err(), "more than the most was given");
        one.shrink(300);
        one.try_grow(100).expect("within the most");
        drop((one, other));
        assert_eq!((pool.reserved(), held.peak()), (0, 700));
        // Without a most the pool still remembers.
        let held = Arc::new(Watched::over(Arc::new(UnboundedMemoryPool::default())));
        let pool: Arc<dyn MemoryPool> = held.clone();
        let one = MemoryConsumer::new("one").register(&pool);
        one.grow(5000);
        drop(one);
        assert_eq!((held.limit(), pool.reserved(), held.peak()), (0, 0, 5000));
    }
}
