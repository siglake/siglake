//! What the questions under way hold together for what they work with: the
//! groups they count, the rows they sort or join. A reader gives them a most
//! (see [`most_for`]) and remembers the most they have held, so that the
//! most can be set from what questions are seen to need.

use std::sync::atomic::{
    AtomicUsize,
    Ordering::{Relaxed, SeqCst},
};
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

/// The share of the memory a reader may count on that the tables it found
/// in the catalog may hold together of themselves unless it is told
/// otherwise: one part in this many. With 8 GiB that is 256 MiB, 4,096
/// small tables or 700 of forty files with a term pack.
pub const TABLES_SHARE: u64 = 32;

/// The bytes the tables found in the catalog may hold together of
/// themselves ([`crate::Options::tables_kept_bytes`]): what the reader was told
/// in MiB, where 0 is any number; told nothing, one part in
/// [`TABLES_SHARE`] of the memory it may count on, and any number where that
/// could not be read.
pub fn tables_most_for(told_mib: Option<u64>, may_count_on: u64) -> u64 {
    match told_mib {
        Some(mib) => mib << 20,
        None => may_count_on / TABLES_SHARE,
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
pub(crate) const OF_ALL: &str = ": of every question's, ";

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

/// Why a question is refused more past the mark of the reader's whole memory
/// ([`Watched`]), whatever it asks for.
const WHILE_FULL: &str = "no question is given more while the reader holds what it does";

/// What helps a question refused so.
pub(crate) const ASK_LATER: &str = "the reader is full: ask again later";

/// `refused`, where it is a refusal of memory, with `how` the question may
/// be asked to take less of what it was refused. That is of the question
/// itself, and stands before what is said of every question's. Where the
/// reader is full, less would be refused as well, and it is told
/// [`ASK_LATER`].
pub(crate) fn less_by(refused: DataFusionError, how: &str) -> DataFusionError {
    match refused {
        DataFusionError::ResourcesExhausted(said) => {
            let (own, of_all) = said.split_at(of_its_own(&said).len());
            let how = if own.contains(WHILE_FULL) { ASK_LATER } else { how };
            DataFusionError::ResourcesExhausted(format!("{own} ({how}){of_all}"))
        }
        err => err,
    }
}

/// Whether a refusal of memory is for what every question holds, and not for
/// the asker's own alone, as one of too large an answer is.
pub(crate) fn is_of_all(said: &str) -> bool {
    said.contains(OF_ALL) || said.contains(NO_MORE)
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

/// What a question holds, for the log: in MiB, and under one MiB in KiB,
/// so that something held is not said to be nothing.
fn held_as(bytes: usize) -> String {
    match bytes >> 20 {
        0 => format!("{} KiB", bytes.div_ceil(1 << 10)),
        mib => format!("{mib} MiB"),
    }
}

/// What the log is told once a second at the most, with how many went
/// unsaid since the last that was said.
#[derive(Debug, Default)]
struct Seldom {
    last: std::sync::Mutex<Option<tokio::time::Instant>>,
    unsaid: std::sync::atomic::AtomicU64,
}

impl Seldom {
    /// `said` as the log is to have it, where a second has passed since
    /// the last that was: with how many went unsaid between the two. Else
    /// nothing, and it is counted with those.
    fn line(&self, said: &str) -> Option<String> {
        let now = tokio::time::Instant::now();
        let mut last = self.last.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if (*last).is_some_and(|at| now.saturating_duration_since(at) < std::time::Duration::from_secs(1)) {
            self.unsaid.fetch_add(1, Relaxed);
            return None;
        }
        *last = Some(now);
        Some(format!("{said} ({} more such went unsaid before this one)", self.unsaid.swap(0, Relaxed)))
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
                    "{additional} more bytes of memory were asked for {}, which holds {} MiB, and {WHILE_FULL}{OF_ALL}the reader holds {} MiB, more than the {} MiB past which none is given more",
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

/// How long a question's reply waits at the most for what the question
/// holds to be given back ([`Mine::back`]), from when it first waits. What
/// a question held is given back as the tasks that worked on it end, each
/// when it next comes to a thread. Measured on a machine of sixteen
/// processors with the release before this wait was made, which went on
/// giving memory to a question it had let go of: a question that held
/// over 28 GiB when its time was over or its asker went, eighty times, was
/// counted to hold under 1 GiB 0.6 to 8.4 s later, 1.2 and 1.8 s in the
/// middle.
/// Such a question is given no more since ([`Own::let_go`]). Past this the
/// wait is given up and the reader's log says so: a task that does not end
/// holds no reply.
pub const BACK_WITHIN: std::time::Duration = std::time::Duration::from_secs(30);

/// What a step is told that asks for memory for a question the reader has
/// let go of. No asker is told it: the question's asker has been told how
/// it ended, or has gone. It is not a question that needed more memory
/// than there was, nor one its asker asked wrongly, and is counted as
/// neither ([`crate::Unanswered`]).
#[derive(Debug)]
pub(crate) struct LetGo;

impl std::fmt::Display for LetGo {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the reader has let go of the question, which is given no more memory")
    }
}

impl std::error::Error for LetGo {}

impl LetGo {
    /// Whether `refused` is this, or was caused by it.
    pub(crate) fn said(refused: &DataFusionError) -> bool {
        std::iter::successors(Some(refused as &(dyn std::error::Error + 'static)), |cause| cause.source()).any(|cause| cause.is::<LetGo>())
    }
}

/// What one question holds of what the questions hold together: every
/// step of its plan asks the reader's count for room through this, which
/// passes it on unchanged and counts it as the question's own, and so does
/// what a table's indexes hold of its answer ([`counted`]). So the reader
/// can tell when what a question held has been given back, which is after
/// the question is let go of and not at once: see [`Mine::back`].
///
/// The two counts are kept in one order, so that the question's is never
/// less than its part of the reader's: what is taken is counted to the
/// question first and to the reader's count after, and what is given back
/// leaves the reader's count first and the question's after. A step has
/// four ways to either count, and no other: it takes without asking
/// (`grow`, and `resize` to more), asks (`try_grow`, and `try_resize` to
/// more), gives back (`shrink`, `try_shrink`, `free`, `resize` and
/// `try_resize` to less, and its end, which frees what it holds), and it
/// registers and ends its registration. What it splits off or hands to
/// another hold of the same registration moves between the two and
/// reaches neither count.
#[derive(Debug)]
pub(crate) struct Own {
    all: Arc<dyn MemoryPool>,
    held: AtomicUsize,
    /// The most it has held at once.
    most: AtomicUsize,
    /// Whether one of its steps was refused room.
    refused: std::sync::atomic::AtomicBool,
    /// The steps registered with this count, those that hold nothing as
    /// well: each may yet take, with or without asking.
    registered: AtomicUsize,
    /// Told each time the question holds nothing, and each time no step
    /// of it is registered.
    nothing: tokio::sync::Notify,
    gone: Arc<Gone>,
    /// The reader has let go of the question,
    let_go: std::sync::atomic::AtomicBool,
    /// and keeps count of it among those it has let go of ([`Gone`]).
    kept: std::sync::atomic::AtomicBool,
    /// The log has said that what it holds was not back [`BACK_WITHIN`]
    /// after it was let go of: said once.
    said: std::sync::atomic::AtomicBool,
    /// What a test holds of a step's asking ([`Asking`]).
    #[cfg(test)]
    asking: Asking,
    /// What the log was told of the waits for this question, as it was
    /// printed, for a test to read.
    #[cfg(test)]
    told: std::sync::Mutex<Vec<String>>,
}

impl Own {
    /// What the question holds now.
    pub(crate) fn held(&self) -> usize {
        self.held.load(SeqCst)
    }

    /// Whether nothing is left of the question that this count can know
    /// of: it holds nothing, and no step of it is registered. A step that
    /// is registered before the first look stays so until what it holds
    /// is back, so the two looks do not miss it between them.
    fn nothing_left(&self) -> bool {
        self.held() == 0 && self.registered.load(SeqCst) == 0
    }

    /// Whether the reader has let go of the question.
    #[cfg(test)]
    pub(crate) fn was_let_go(&self) -> bool {
        self.let_go.load(SeqCst)
    }

    /// What the log was told of the waits for this question since a test
    /// last asked.
    #[cfg(test)]
    fn told(&self) -> Vec<String> {
        std::mem::take(&mut *self.told.lock().expect("what the log was told"))
    }

    /// Whether a step of it was refused room, however that step then said so:
    /// some say that they may write to no disk.
    pub(crate) fn was_refused(&self) -> bool {
        self.refused.load(Relaxed)
    }

    /// The most the question has held, what its steps were refused among it.
    pub(crate) fn most(&self) -> usize {
        self.most.load(Relaxed)
    }

    fn more(&self, bytes: usize) {
        let before = self.held.fetch_add(bytes, SeqCst);
        self.most.fetch_max(before + bytes, Relaxed);
    }

    /// Whoever takes the count to nothing wakes the wait: also where what
    /// was counted for a step's asking is taken back because the step was
    /// refused, so a wait that saw a count that came and went looks again.
    fn less(&self, bytes: usize) {
        if bytes > 0 && self.held.fetch_sub(bytes, SeqCst) == bytes {
            self.nothing.notify_waiters();
        }
    }

    /// The reader lets go of the question: it has been refused or has
    /// failed, its time is over, its asker has gone, or it has been
    /// answered. From here on it is refused whatever memory it asks for
    /// ([`LetGo`]), so that a step still at work that takes a refusal for
    /// its end ends where it next asks: left to themselves the steps work
    /// on until their tasks are ended, each when it next comes to a thread
    /// and those that feed it only after it. Not every step asks, and not
    /// every one that is refused ends, see the reader's documents: those
    /// end with their tasks, as they always did. And what the question
    /// holds still is counted as on its way back ([`Gone`]).
    pub(crate) fn let_go(self: &Arc<Self>) {
        self.let_go_of(false)
    }

    /// The same, where whoever lets go of it knows whether `others` hold
    /// what its plan was run with.
    fn let_go_of(self: &Arc<Self>, others: bool) {
        // Said before anyone looks at what the question holds, and in the
        // one order with a step's asking: see `try_grow`.
        self.let_go.store(true, SeqCst);
        // Kept count of where something is counted to it or may yet be.
        // A step that holds memory holds this as well, and a question's
        // own hold on it is two ([`Mine`]); a task that holds nothing yet
        // holds what the plan is run with.
        if (others || self.held() > 0 || Arc::strong_count(self) > 2) && !self.kept.swap(true, Relaxed) {
            self.gone.still().push((self.clone(), tokio::time::Instant::now()));
        }
    }

    /// Wait until the question holds nothing and no step of it is
    /// registered, `within` at the most: whether that is so.
    async fn back(&self, within: std::time::Duration) -> bool {
        let nothing = async {
            loop {
                // Listening before the look, so that what is given back
                // between the look and the wait is not missed.
                let told = self.nothing.notified();
                tokio::pin!(told);
                told.as_mut().enable();
                if self.nothing_left() {
                    return;
                }
                told.await;
            }
        };
        tokio::time::timeout(within, nothing).await.is_ok()
    }

    /// Count that what the question holds was not back [`BACK_WITHIN`]
    /// after it was let go of: whether this is the first that was seen of
    /// it, which is when the log is told.
    fn late(&self) -> bool {
        let first = !self.said.swap(true, Relaxed);
        if first {
            self.gone.not_back.fetch_add(1, Relaxed);
        }
        first
    }
}

impl std::fmt::Display for Own {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.all)
    }
}

/// Every method a count has is passed on: none is left to what the trait
/// does unless told.
impl MemoryPool for Own {
    fn name(&self) -> &str {
        self.all.name()
    }

    /// A step that is registered may take, also without asking and also
    /// where it holds nothing: the wait for what a question held holds
    /// until the last of them has ended ([`Mine::back`]).
    fn register(&self, consumer: &MemoryConsumer) {
        self.registered.fetch_add(1, SeqCst);
        self.all.register(consumer)
    }

    fn unregister(&self, consumer: &MemoryConsumer) {
        self.all.unregister(consumer);
        if self.registered.fetch_sub(1, SeqCst) == 1 {
            self.nothing.notify_waiters();
        }
    }

    /// What a step takes without asking is counted, and is not refused:
    /// also of a question let go of. To the question first.
    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        self.more(additional);
        #[cfg(test)]
        self.asking.counted.pass();
        self.all.grow(reservation, additional);
    }

    /// Out of the reader's count first.
    fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
        self.all.shrink(reservation, shrink);
        #[cfg(test)]
        self.asking.back.pass();
        self.less(shrink);
    }

    /// What a step asks for is counted to the question first, then the
    /// step looks whether the reader has let go, and only then is the
    /// reader's count asked. Whoever lets go says so first and looks at
    /// what the question holds after ([`Own::let_go_of`], [`Mine::back`]):
    /// so either the step finds that the reader has let go, and is
    /// refused, or the look finds what the step asks for, and the wait
    /// holds for it. In the order this had before, with the question's
    /// count last, a step that had looked a moment before the reader let
    /// go was given what it asked for after the wait had found nothing
    /// held: seen once in some thousands of runs on a busy machine, as
    /// the 5,488 bytes of a hash aggregate that a task come late to its
    /// thread was building. Refused, by this or by the reader's count,
    /// what was counted for the asking is taken back, which wakes a wait
    /// that saw it ([`Own::less`]).
    fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> Result<()> {
        if additional == 0 {
            return self.all.try_grow(reservation, additional);
        }
        // A question let go of before this is refused with nothing counted.
        if self.let_go.load(SeqCst) {
            return Err(DataFusionError::External(Box::new(LetGo)));
        }
        self.more(additional);
        #[cfg(test)]
        self.asking.counted.pass();
        if self.let_go.load(SeqCst) {
            self.less(additional);
            return Err(DataFusionError::External(Box::new(LetGo)));
        }
        #[cfg(test)]
        self.asking.looked.pass();
        let given = self.all.try_grow(reservation, additional);
        if given.is_err() {
            self.refused.store(true, Relaxed);
            self.less(additional);
        }
        given
    }

    /// Of every question's, as the steps of a plan that ask it mean it.
    fn reserved(&self) -> usize {
        self.all.reserved()
    }

    fn memory_limit(&self) -> MemoryLimit {
        self.all.memory_limit()
    }
}

/// What a reader past the mark of its whole memory does before it tells a
/// question that it was given up or failed: it has its allocator give
/// back to the system the room it holds that was freed whole
/// ([`give_back`] says which that is), and the reply waits for that.
/// What the question held is freed as its tasks end, and is the
/// allocator's then and not yet the system's. The allocator has no clock
/// of its own: what was freed waits in its arena, and once a second has
/// passed since the first of what waits in an arena was freed, all that
/// waits there is given back, a few arenas at a time and only when a
/// thread gives the occasion: it gives back a page that emptied or
/// abandons one, it ends, it collects as each does now and then while
/// it allocates, or it asks. That is seconds in a reader at work, and
/// in one left alone a second or two after a question's end, when a
/// thread of the reader's own gives the occasion ([`crate::giving`]). The
/// process is past the
/// mark until it has, and what is asked the moment the reply arrives is
/// given up by the mark for memory that no question holds.
/// One asking at a time, and none
/// within [`Full::EVERY`] of the end of the last: so replies that fail
/// together wait for one asking, and one that waited for another's makes
/// none of its own after it (unless it comes to look [`Full::EVERY`] or
/// more after that one ended), however long an asking takes and whether
/// or not it brings the process under the mark. No reply waits for it
/// past its question's own time; one whose question has none waits for
/// the asking under way to its end, which nothing else bounds. The
/// asking takes as long as the allocator has to hand on: tenths of a
/// second for tens of GiB, on a thread of its own from the runtime's
/// pool for work that blocks.
#[derive(Debug)]
pub(crate) struct Full {
    /// The mark (0: none), what reads what the process holds, and what
    /// has the allocator give back.
    mark: u64,
    read: fn() -> u64,
    give: fn(),
    /// The time, which a test steps itself.
    now: fn() -> std::time::Instant,
    /// Held by the asking under way until it has ended, whoever waits for
    /// it: with when the last ended.
    last: Arc<tokio::sync::Mutex<Option<std::time::Instant>>>,
}

impl Default for Full {
    fn default() -> Full {
        Full::past(0, || 0, || {}, std::time::Instant::now)
    }
}

impl Full {
    /// How soon after one asking of the allocator ended the next may begin.
    pub(crate) const EVERY: std::time::Duration = std::time::Duration::from_secs(1);

    pub(crate) fn past(mark: u64, read: fn() -> u64, give: fn(), now: fn() -> std::time::Instant) -> Full {
        Full { mark, read, give, now, last: Default::default() }
    }

    /// Where the process is past the mark, have the allocator give back
    /// what it holds that was freed whole, unless it was asked within
    /// [`Full::EVERY`], and wait for it, `no_later` at the most. What
    /// the process holds is read anew each time: the reading the refusals
    /// go by may be some milliseconds old ([`Memory`]).
    async fn given_back(&self, no_later: Option<tokio::time::Instant>) {
        if self.mark == 0 || (self.read)() <= self.mark {
            return;
        }
        let (mark, read, give, now, last) = (self.mark, self.read, self.give, self.now, self.last.clone());
        let asked = async move {
            // One at a time: whoever waited here for another's asking
            // looks again, and finds it done.
            let mut last = last.lock_owned().await;
            let before = read();
            if before <= mark || (*last).is_some_and(|ended| now().saturating_duration_since(ended) < Full::EVERY) {
                return;
            }
            let began = now();
            // It goes on to its end whoever waits for it, and no other
            // begins until then: the hold on `last` goes with it.
            let _ = tokio::task::spawn_blocking(move || {
                give();
                *last = Some(now());
                eprintln!(
                    "the reader held {} MiB, past the {} MiB at which a question that asks for more memory is given up, when a question was to be told that it had failed: its allocator was asked to give back what it held that was freed whole, and the reader holds {} MiB {:.0} ms later",
                    before >> 20,
                    mark >> 20,
                    read() >> 20,
                    now().saturating_duration_since(began).as_secs_f64() * 1e3
                );
            })
            .await;
        };
        match no_later {
            Some(at) => {
                let _ = tokio::time::timeout_at(at, asked).await;
            }
            None => asked.await,
        }
    }
}

/// Have the allocator give back to the system the room it holds that was
/// freed whole ([`siglake::heap::collect`] of all, which is `mi_collect(true)`
/// for a thread the allocator knows, and makes the thread known first: a
/// guard, a thread just started in the runtime's pool having been known
/// to the allocator each time it was tried):
/// the free pages of the calling thread's own heap, and what the
/// allocator's arenas hold of pages that emptied and went back to them,
/// whichever thread freed them. The heaps of the threads that run the
/// questions are not gone through: what is free inside a page one of them
/// has in use stays there, and nothing a question holds is touched. What
/// was given back is had from the system anew when it is next taken. The
/// arenas are gone through by one thread at a time, and a call that
/// comes while another thread does so passes them over: such an asking
/// gives back next to nothing, and the line in the log shows it. Any
/// thread of the reader's but one may be that other thread: one that
/// frees or allocates, where something has come due, one that ends,
/// whatever is due, and one whose allocation found no room; the threads
/// that answer questions and those that answer nobody. The reader's own
/// thread that gives the allocator its occasion ([`crate::giving`]) is
/// the one that may not: the allocator is asked by one thread at a time,
/// so this asking waits for that thread's turn to end, and then goes
/// through the arenas itself.
fn give_back() {
    siglake::heap::collect(siglake::heap::Give::All);
}

/// The questions the reader has let go of that hold something still, or
/// may: one refused or failed, one that ran out of time, one whose asker
/// went away, one whose answer was cut at its most rows. What they hold
/// is on its way back, and is counted with what the questions under way
/// hold until it is.
#[derive(Debug, Default)]
pub(crate) struct Gone {
    /// Each with when it was let go of.
    still: std::sync::Mutex<Vec<(Arc<Own>, tokio::time::Instant)>>,
    /// The replies that waited for what their question held, and how long
    /// they waited together.
    replies_waited: std::sync::atomic::AtomicU64,
    waited_nanos: std::sync::atomic::AtomicU64,
    /// The questions that held memory still [`BACK_WITHIN`] after they
    /// were let go of.
    not_back: std::sync::atomic::AtomicU64,
    /// What the reader does past the mark of its whole memory before a
    /// question is told that it failed.
    full: Full,
    /// What the log is told of the replies that did not wait past their
    /// question's own time: of those that waited for memory, and of those
    /// that waited for steps that held none, each once a second at the
    /// most and each with its own count of what went unsaid.
    its_time_memory: Seldom,
    its_time_steps: Seldom,
}

/// What the reader counts of the waits for memory on its way back.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Waited {
    /// Replies that waited for what their question held to be given back,
    /// and questions begun again for a table that moved on that waited so
    /// for what their reading before held: one for each such wait.
    pub replies: u64,
    /// The seconds they waited together.
    pub seconds: f64,
    /// Questions that held memory still [`BACK_WITHIN`] after the reader
    /// let go of them: seen by the reply that waited so long for it, or
    /// at a look at the questions let go of, which each question that
    /// begins takes and each reading of what they hold.
    pub not_back: u64,
}

impl Gone {
    /// Of a reader that gives a question no more memory while the process
    /// holds more than `mark` bytes (0: whatever it holds).
    pub(crate) fn past(mark: u64) -> Gone {
        Gone { full: Full::past(mark, siglake::metrics::rss_bytes, give_back, std::time::Instant::now), ..Gone::default() }
    }

    /// The questions let go of. Whoever held them when it failed left them
    /// as they are: a question is let go of wherever it ends, and that is
    /// not where a second failure may be made of the first.
    fn still(&self) -> std::sync::MutexGuard<'_, Vec<(Arc<Own>, tokio::time::Instant)>> {
        self.still.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// What they hold together. A look: one that nothing else holds has no
    /// step left to count anything to it, and is kept count of no longer;
    /// nor is one that holds nothing [`BACK_WITHIN`] after it was let go
    /// of and of which no step is registered. One with a step registered
    /// is kept count of for as long as the step is there: the step may
    /// yet take without asking, long after a reply stopped waiting for
    /// it, and what it takes then is on its way back as anything else a
    /// question let go of holds, whenever anyone looks. One that holds
    /// something [`BACK_WITHIN`] after it was let go of is said to, once.
    pub(crate) fn held(&self) -> usize {
        let now = tokio::time::Instant::now();
        let (mut all, mut late) = (0, Vec::new());
        {
            let mut still = self.still();
            still.retain(|(own, since)| Arc::strong_count(own) > 1 && (own.held() > 0 || own.registered.load(SeqCst) > 0 || now.saturating_duration_since(*since) < BACK_WITHIN));
            for (own, since) in still.iter() {
                let (held, since) = (own.held(), now.saturating_duration_since(*since));
                all += held;
                if held > 0 && since >= BACK_WITHIN && own.late() {
                    late.push((since, held));
                }
            }
        }
        // Said once whoever lets go of a question is no longer kept from it.
        for (since, held) in late {
            eprintln!("a question the reader let go of {:.1} s ago holds {} of memory still: its tasks have not ended", since.as_secs_f64(), held_as(held));
        }
        all
    }

    pub(crate) fn waited(&self) -> Waited {
        Waited { replies: self.replies_waited.load(Relaxed), seconds: self.waited_nanos.load(Relaxed) as f64 / 1e9, not_back: self.not_back.load(Relaxed) }
    }

    /// The questions let go of that are kept count of.
    #[cfg(test)]
    pub(crate) fn let_go(&self) -> Vec<Arc<Own>> {
        self.still().iter().map(|(own, _)| own.clone()).collect()
    }
}

/// A question's hold on its own count while the reader answers it: what
/// its plan is made and run with ([`Mine::env`], [`Mine::own`]). Let go of
/// with the question, however that ends; what the question holds then is
/// counted as on its way back ([`Gone`]).
pub(crate) struct Mine {
    own: Arc<Own>,
    env: Arc<datafusion::execution::runtime_env::RuntimeEnv>,
    /// Its reply has waited for what it holds, which is counted once,
    waiting: std::sync::atomic::AtomicBool,
    /// from this moment, whoever waits and however often,
    first: std::sync::OnceLock<tokio::time::Instant>,
    /// and the wait has run to its end: it is not waited for again.
    waited: std::sync::atomic::AtomicBool,
}

impl Mine {
    /// For a question of a reader whose questions are counted in `all`,
    /// with the rest of `env` as it is.
    pub(crate) fn of(all: Arc<dyn MemoryPool>, env: &datafusion::execution::runtime_env::RuntimeEnv, gone: Arc<Gone>) -> Mine {
        // Each question that begins looks at those let go of: so they are
        // kept count of no longer than a look keeps them ([`Gone::held`]:
        // while they hold something or a step of theirs is registered,
        // and [`BACK_WITHIN`] from the let-go whatever they hold),
        // however seldom anyone reads what they hold.
        gone.held();
        let own = Arc::new(Own {
            all,
            held: AtomicUsize::new(0),
            most: AtomicUsize::new(0),
            refused: std::sync::atomic::AtomicBool::new(false),
            registered: AtomicUsize::new(0),
            nothing: tokio::sync::Notify::new(),
            gone,
            let_go: Default::default(),
            kept: Default::default(),
            said: Default::default(),
            #[cfg(test)]
            asking: Default::default(),
            #[cfg(test)]
            told: Default::default(),
        });
        let env = env_of(&own, env);
        let mine = Mine { own, env, waiting: Default::default(), first: Default::default(), waited: Default::default() };
        // Whoever began the work this is part of says so if it lets go of
        // it. If it has already, the question is let go of from its start.
        if LEAVE.try_with(|leave| leave.question(&mine.own)).unwrap_or(false) {
            mine.own.let_go();
        }
        mine
    }

    /// What the steps of the question's plan are run with.
    pub(crate) fn env(&self) -> Arc<datafusion::execution::runtime_env::RuntimeEnv> {
        self.env.clone()
    }

    /// The question's count, for what is made of its plan to find
    /// ([`own_of`]).
    pub(crate) fn own(&self) -> Arc<Own> {
        self.own.clone()
    }

    /// Wait for what the question holds to be given back, once the reading
    /// for it has been let go of because it was refused or failed, and
    /// before its asker is told so: so that the next question, which may
    /// be the same asker's and sent the moment the reply arrives, is not
    /// refused for memory the one before it is still counted to hold. A
    /// question that holds nothing, and of which no step is registered
    /// still, waits for nothing; a step that is registered and holds
    /// nothing may yet take, without asking as well, and is waited for
    /// until it has ended. What is not waited for is a task of which no
    /// step is registered when the wait looks, every other having ended:
    /// one that has built none yet, or whose earlier steps have ended.
    /// What its steps then ask for is refused. On a reader with a most
    /// that is all they can do: every step of the engine asks before it
    /// first takes, and takes without asking only what follows something
    /// it was given (a sort, for rows in hand as it writes them out) or
    /// where temporary files may be written, which they may not with a
    /// most. On a reader with no most the join of two sorted sides, built
    /// so late, takes without asking the room of its keys as it writes
    /// its rows out, and of each whole batch as it reads it back to give
    /// them; and a nested loop join that the mark had turned to a
    /// temporary file before the let-go takes without asking as it reads
    /// that back, its step registered all the while. Both are counted as
    /// on its way back for as long as the reader keeps count of the
    /// question ([`Gone::held`]): [`BACK_WITHIN`] from the let-go, and
    /// past that while it holds something or a step of it is registered.
    /// Past that count is only a step built later still, after a look
    /// that found neither. No longer than
    /// [`BACK_WITHIN`], nor past `no_later`, when the question's own time
    /// is over: the log says either. A wait that ran to its end is not
    /// begun again; one its caller let go of in the middle is gone on
    /// with by whoever calls next, and [`BACK_WITHIN`] is counted from the
    /// first of them, not from each. A question begun again for a table
    /// that moved on waits so for what its reading before held, before it
    /// begins again. Nothing waits for an asker who has gone: there is no
    /// reply to hold, and no wait is counted.
    pub(crate) async fn back(&self, no_later: Option<tokio::time::Instant>) {
        self.wait(Wait::Reply, no_later).await;
        // What the question held is counted to no one now, and may be the
        // allocator's still: a reader past its mark has it handed on
        // before the asker is told ([`Full`]). Not for an asker who has
        // gone, who is told nothing.
        if !left() {
            self.own.gone.full.given_back(no_later).await;
        }
    }

    /// The same wait, before the question is begun again for a table that
    /// moved on: for what the reading that is not kept holds. It has no
    /// end of its own but [`BACK_WITHIN`]: it is within the question's
    /// time where the question has one, and ends with it, the question
    /// then being out of time. It is counted with the replies' waits
    /// ([`Waited::replies`]), and the log says which of the two it was.
    pub(crate) async fn back_before_again(&self) {
        self.wait(Wait::Again, None).await;
    }

    async fn wait(&self, of: Wait, no_later: Option<tokio::time::Instant>) {
        self.own.let_go();
        if self.own.nothing_left() || self.waited.load(Relaxed) || left() {
            return;
        }
        let now = tokio::time::Instant::now();
        let first = *self.first.get_or_init(|| now);
        let (until, its_time) = match (first.checked_add(BACK_WITHIN), no_later) {
            (Some(longest), Some(at)) if at < longest => (at, true),
            (Some(longest), _) => (longest, false),
            (None, at) => (at.unwrap_or(now), true),
        };
        let gone = &self.own.gone;
        // With no time left there is no wait, and none is counted.
        let back = now < until && {
            if !self.waiting.swap(true, Relaxed) {
                gone.replies_waited.fetch_add(1, Relaxed);
            }
            // For as long as it was waited, however the wait ends.
            struct Waiting<'a>(&'a Gone, tokio::time::Instant);
            impl Drop for Waiting<'_> {
                fn drop(&mut self) {
                    self.0.waited_nanos.fetch_add(self.1.elapsed().as_nanos() as u64, Relaxed);
                }
            }
            let _waiting = Waiting(gone, now);
            self.own.back(until.saturating_duration_since(now)).await
        };
        self.waited.store(true, Relaxed);
        if back {
            return;
        }
        let (waited, held, steps) = (first.elapsed().as_secs_f64(), self.own.held(), self.own.registered.load(SeqCst));
        let said = match (its_time, of) {
            // Nothing is held, and a step is there still: said as that,
            // and not counted with the questions whose memory was not
            // back. (Nothing held and no step: it came back as the wait
            // ended, and there is nothing to say.)
            (false, _) if held == 0 => (steps > 0).then(|| of.no_longer_for_steps(waited, steps)),
            (false, _) if self.own.late() => Some(of.no_longer(waited, held)),
            // At the question's own time the reply says what it waited
            // for as well: memory, or steps that hold none.
            (true, Wait::Reply) if held > 0 || steps > 0 => Some(its_time_over(waited, held, steps)),
            _ => None,
        };
        let Some(said) = said else { return };
        // A wait that ran as long as one may is said each time. One cut
        // by its question's own time is said once a second at the most:
        // many questions may come to their time together.
        let line = match (its_time, held) {
            (false, _) => Some(said),
            (true, 0) => self.own.gone.its_time_steps.line(&said),
            (true, _) => self.own.gone.its_time_memory.line(&said),
        };
        let Some(line) = line else { return };
        eprintln!("{line}");
        // What a test reads is what was printed, not what might have been.
        #[cfg(test)]
        self.own.told.lock().expect("what the log was told").push(line);
    }
}

/// Which wait for what a question holds it is: the wait of the reply that
/// says why the question has no answer, or the wait before the question
/// is begun again for a table that moved on.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Wait {
    Reply,
    Again,
}

impl Wait {
    /// What the log says of a wait that was as long as one may be, for
    /// the `held` bytes that were not back.
    fn no_longer(self, waited: f64, held: usize) -> String {
        let held = held_as(held);
        match self {
            Wait::Reply => format!("the reply to a question waited {waited:.1} s for the {held} of memory the question holds still, and waits no longer: the question's tasks have not ended"),
            Wait::Again => {
                format!("a question begun again for a table that moved on waited {waited:.1} s before it began again, for the {held} of memory its reading before holds still, and waits no longer: that reading's tasks have not ended")
            }
        }
    }
}

impl Wait {
    /// What the log says of a wait that was as long as one may be for
    /// steps that hold nothing and have not ended.
    fn no_longer_for_steps(self, waited: f64, steps: usize) -> String {
        let whose = match self {
            Wait::Reply => "the reply to a question",
            Wait::Again => "a question begun again for a table that moved on",
        };
        format!("{whose} waited {waited:.1} s for steps of {} that hold no memory and may yet take some ({steps} registered still), and waits no longer: the question's tasks have not ended", match self {
            Wait::Reply => "the question",
            Wait::Again => "its reading before",
        })
    }
}

/// What the log says of a reply that did not wait past its question's own
/// time: for the memory the question holds still (`held` bytes), or, where
/// it holds none, for the steps of it that are registered still.
fn its_time_over(waited: f64, held: usize, steps: usize) -> String {
    match held {
        0 => format!("the reply to a question waited {waited:.1} s for steps of the question that hold no memory and may yet take some ({steps} registered still), until the question's own time was over: its asker is told, and what they take is on its way back"),
        _ => format!("the reply to a question waited {waited:.1} s for the {} of memory the question holds still, until the question's own time was over: its asker is told, and what it holds is on its way back", held_as(held)),
    }
}

/// What a test holds of a step between the question's count and the
/// reader's: gates the step waits at while the test holds them shut. One
/// when what it takes has been counted to the question and the reader's
/// count has not been told, before a step that asks looks whether the
/// reader has let go; one after that look and before the reader's count is
/// asked ([`Own::try_grow`]); and one when what it gives back is out of the
/// reader's count and not yet out of the question's.
#[cfg(test)]
#[derive(Debug, Default)]
struct Asking {
    counted: Gate,
    looked: Gate,
    back: Gate,
}

/// A gate of a test's: whoever passes is counted as it comes, and waits
/// while the gate is shut.
#[cfg(test)]
#[derive(Debug, Default)]
pub(crate) struct Gate {
    /// Whether it is shut, and how many have come to it.
    at: std::sync::Mutex<(bool, u64)>,
    moved: std::sync::Condvar,
}

#[cfg(test)]
impl Gate {
    fn at(&self) -> std::sync::MutexGuard<'_, (bool, u64)> {
        self.at.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(crate) fn shut(&self) {
        self.at().0 = true;
    }

    pub(crate) fn open(&self) {
        self.at().0 = false;
        self.moved.notify_all();
    }

    pub(crate) fn pass(&self) {
        let mut at = self.at();
        at.1 += 1;
        self.moved.notify_all();
        while at.0 {
            at = self.moved.wait(at).unwrap_or_else(std::sync::PoisonError::into_inner);
        }
    }

    /// Wait until `come` have come to it.
    pub(crate) fn come(&self, come: u64) {
        let mut at = self.at();
        while at.1 < come {
            let (still, waited) = self.moved.wait_timeout(at, std::time::Duration::from_secs(20)).unwrap_or_else(std::sync::PoisonError::into_inner);
            assert!(still.1 >= come || !waited.timed_out(), "no one came to a test's gate");
            at = still;
        }
    }
}

impl Drop for Mine {
    fn drop(&mut self) {
        // A task of the plan that is still to end holds what the plan was
        // run with, and may yet take memory without asking.
        self.own.let_go_of(Arc::strong_count(&self.env) > 1);
    }
}

/// `env` with the count of one question in place of every question's:
/// every other part is the reader's own.
fn env_of(own: &Arc<Own>, env: &datafusion::execution::runtime_env::RuntimeEnv) -> Arc<datafusion::execution::runtime_env::RuntimeEnv> {
    Arc::new(datafusion::execution::runtime_env::RuntimeEnv {
        memory_pool: own.clone(),
        disk_manager: env.disk_manager.clone(),
        cache_manager: env.cache_manager.clone(),
        object_store_registry: env.object_store_registry.clone(),
    })
}

/// What the steps of a plan are run with when they are run while the plan
/// is made at `state`, as the reading for a count is: counted to the
/// question the session is of, where it is of one.
pub(crate) fn task_of(state: &dyn datafusion::catalog::Session) -> Arc<datafusion::execution::TaskContext> {
    let task = state.task_ctx();
    match own_of(state.config()) {
        Some(own) => of_question(task, own),
        None => task,
    }
}

/// One like `task`, whose steps ask `memory` for theirs.
pub(crate) fn with_memory(task: &datafusion::execution::TaskContext, memory: Arc<dyn MemoryPool>) -> Arc<datafusion::execution::TaskContext> {
    let env = task.runtime_env();
    let env = datafusion::execution::runtime_env::RuntimeEnv {
        memory_pool: memory,
        disk_manager: env.disk_manager.clone(),
        cache_manager: env.cache_manager.clone(),
        object_store_registry: env.object_store_registry.clone(),
    };
    Arc::new(like(task, Arc::new(env)))
}

/// One like `task`, with the parts of a question's making that `env` has.
fn like(task: &datafusion::execution::TaskContext, env: Arc<datafusion::execution::runtime_env::RuntimeEnv>) -> datafusion::execution::TaskContext {
    datafusion::execution::TaskContext::new(
        task.task_id(),
        task.session_id(),
        task.session_config().clone(),
        task.scalar_functions().clone(),
        task.higher_order_functions().clone(),
        task.aggregate_functions().clone(),
        task.window_functions().clone(),
        env,
    )
}

/// `task`, with what is run with it counted to the question `own` is of.
fn of_question(task: Arc<datafusion::execution::TaskContext>, own: Arc<Own>) -> Arc<datafusion::execution::TaskContext> {
    let env = env_of(&own, &task.runtime_env());
    // The session makes one for whoever asks, which nothing else holds.
    // Were one held elsewhere, one like it is made: what is run with it is
    // counted to the question either way.
    Arc::new(match Arc::try_unwrap(task) {
        Ok(task) => task.with_runtime(env),
        Err(task) => like(&task, env),
    })
}

/// The count of the question `config` is of, where it is of one: what is
/// made of a question's plan is given the question's session, and finds
/// there whose it is.
pub(crate) fn own_of(config: &datafusion::execution::config::SessionConfig) -> Option<Arc<Own>> {
    config.get_extension::<Own>()
}

tokio::task_local! {
    /// The count of the question the task works for: see [`counted`].
    static OWN: Arc<Own>;
    /// The question the work begun for a request is for: see [`leaving`].
    static LEAVE: Arc<Leave>;
}

/// `work`, with the room it asks of a table's indexes counted to the
/// question `own` is of ([`room_of`]). Where the work is given a task of its
/// own, that is where this is said.
pub(crate) async fn counted<T>(own: Option<Arc<Own>>, work: impl std::future::Future<Output = T>) -> T {
    match own {
        Some(own) => OWN.scope(own, work).await,
        None => work.await,
    }
}

/// Where room is asked for by a table whose own count is `table`: the
/// count of the question this task works for, where it works for one.
pub(crate) fn room_of(table: &Arc<dyn MemoryPool>) -> Arc<dyn MemoryPool> {
    OWN.try_with(|own| own.clone() as Arc<dyn MemoryPool>).unwrap_or_else(|_| table.clone())
}

/// The question that work begun for a request is for, known to whoever
/// began the work: so that the question is let go of the moment the work
/// is, as when its asker goes away, and not when the task it is on next
/// comes to a thread to be ended.
///
/// And what the question reads of its tables with it: the reading of its
/// plan is let go of in that moment too ([`crate::parquet_io::Reading`]),
/// so that its row groups have no turn at the scans' room and its scans'
/// reads none at a table's pace while the task waits for a thread.
#[derive(Debug, Default)]
pub(crate) struct Leave {
    question: std::sync::Mutex<std::sync::Weak<Own>>,
    /// What the question reads its tables by ([`reads_for`]): its share of
    /// the scans' room, which knows the reading of its plan, and the room
    /// where there is one.
    reads: std::sync::Mutex<(std::sync::Weak<crate::parquet_io::RoomShare>, Option<std::sync::Weak<crate::parquet_io::ScanRoom>>)>,
    /// The work has been let go of.
    gone: std::sync::atomic::AtomicBool,
    /// The question is long to plan ([`crate::still_asked::aside`]).
    long: std::sync::atomic::AtomicBool,
}

impl Leave {
    /// The work is let go of, and its question with it: the one it is for
    /// now, and any it begins after this.
    pub(crate) fn gone(&self) {
        // Said before the question is looked for: one that begins in this
        // moment has either put itself here by then, or finds this said.
        // The race this order closes is with a question that says what it
        // reads, or that it is the work's, while the work is let go of
        // ([`Leave::reads`], [`Leave::question`]), which puts itself here
        // and then looks for this. Looked for first and said after, a
        // question that came between the two would not be found here and
        // would not find this said: it would read on with every turn.
        self.gone.store(true, std::sync::atomic::Ordering::SeqCst);
        // What it reads first: the room its row groups waited for is
        // another question's to take before anything of this one fails.
        let (share, room) = self.reads.lock().unwrap_or_else(std::sync::PoisonError::into_inner).clone();
        if let Some(share) = share.upgrade() {
            share.let_go(room.and_then(|room| room.upgrade()).as_ref());
        }
        let own = self.question.lock().unwrap_or_else(std::sync::PoisonError::into_inner).upgrade();
        if let Some(own) = own {
            own.let_go();
        }
    }

    /// The work reads its tables by `share` from here on, and its row
    /// groups wait for `room`: whether the work has been let go of
    /// already.
    fn reads(&self, share: &Arc<crate::parquet_io::RoomShare>, room: Option<&Arc<crate::parquet_io::ScanRoom>>) -> bool {
        *self.reads.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = (Arc::downgrade(share), room.map(Arc::downgrade));
        self.gone.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// The work is for the question `own` is of from here on: whether the
    /// work has been let go of already.
    fn question(&self, own: &Arc<Own>) -> bool {
        *self.question.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Arc::downgrade(own);
        self.gone.load(std::sync::atomic::Ordering::SeqCst)
    }
}

/// `work`, whose question `leave` is told of when it has one ([`Mine::of`]).
pub(crate) async fn leaving<T>(leave: Arc<Leave>, work: impl std::future::Future<Output = T>) -> T {
    LEAVE.scope(leave, work).await
}

/// The question that this task works on is long to plan.
pub(crate) fn takes_long() {
    let _ = LEAVE.try_with(|leave| leave.long.store(true, std::sync::atomic::Ordering::Relaxed));
}

/// Whether [`takes_long`] was said of it.
pub(crate) fn is_long() -> bool {
    LEAVE.try_with(|leave| leave.long.load(std::sync::atomic::Ordering::Relaxed)).unwrap_or(false)
}

/// Whether the work this task is of was let go of: its asker is gone, or was
/// told that its time is over.
pub(crate) fn is_let_go() -> bool {
    LEAVE.try_with(|leave| leave.gone.load(std::sync::atomic::Ordering::SeqCst)).unwrap_or(false)
}

/// The question this task's work is for reads its tables by `share`, and
/// its row groups wait for `room`: whoever began the work is told so
/// ([`Leave`]), and lets go of what the question reads the moment it lets
/// go of the work. If it has already, that is done here, and the
/// question's plan is of a reading that is gone from its start.
///
/// Said only in work that lasts as long as the question's rows are read.
/// Work is let go of when what it gave has been taken as well as when it
/// is given up, and either way lets go of what was said here: said in
/// work whose result carries rows that are still to be read, as a reply
/// in parts is carried out of the work that asks the reader for a tool's
/// call, the reading of those rows would be let go of as that work ended,
/// with the rows still wanted.
pub(crate) fn reads_for(share: &Arc<crate::parquet_io::RoomShare>, room: Option<&Arc<crate::parquet_io::ScanRoom>>) {
    if LEAVE.try_with(|leave| leave.reads(share, room)).unwrap_or(false) {
        share.let_go(room);
    }
}

/// Whether whoever began the work this task is part of has let go of it:
/// what its question yields after that is no one's answer, and how it
/// ended is not counted from it.
pub(crate) fn left() -> bool {
    LEAVE.try_with(|leave| leave.gone.load(std::sync::atomic::Ordering::SeqCst)).unwrap_or(false)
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
        // What makes it less is of the question, and is told to whom that alone is told.
        let how = less_by(DataFusionError::ResourcesExhausted(said.clone()), "ask for less").to_string();
        assert!(of_its_own(&how).ends_with("hold no more together (ask for less)") && how.ends_with(said.split_once(OF_ALL).unwrap().1), "{how}");
        assert!(matches!(less_by(DataFusionError::Plan("no".into()), "ask for less"), DataFusionError::Plan(said) if said == "no"));
        // What DataFusion says of the same refusal, which the reader's log has, is what would have been said.
        let plain: Arc<dyn MemoryPool> = Arc::new(TrackConsumersPool::new(GreedyMemoryPool::new(4 << 20), std::num::NonZeroUsize::new(5).expect("five")));
        let theirs = MemoryConsumer::new("GroupedHashAggregateStream[0] (max(payroll.salary))").register(&plain);
        theirs.try_grow(3 << 20).expect("within the most");
        let listed = MemoryConsumer::new("ExternalSorter[2]").register(&plain).try_grow(2 << 20).expect_err("more than the most was given").to_string();
        assert!(names_others(&listed) && listed.contains("payroll"), "{listed}");
    }

    /// A reader's count with a most of 1000 bytes, those of its questions
    /// it has let go of, and what a question is made with over them.
    fn counted_over() -> (Arc<Watched>, Arc<Gone>, datafusion::execution::runtime_env::RuntimeEnv) {
        use datafusion::execution::memory_pool::GreedyMemoryPool;
        (Arc::new(Watched::over(Arc::new(GreedyMemoryPool::new(1000)))), Arc::default(), datafusion::execution::runtime_env::RuntimeEnv::default())
    }

    /// A step of the question `mine` is of: what it holds is counted to it.
    fn step_of(mine: &Mine, name: &str) -> MemoryReservation {
        MemoryConsumer::new(name).register(&mine.env().memory_pool)
    }

    #[test]
    fn what_a_question_holds_is_counted_as_its_own_and_with_every_questions() {
        let (all, gone, env) = counted_over();
        let (one, other) = (Mine::of(all.clone(), &env, gone.clone()), Mine::of(all.clone(), &env, gone.clone()));
        let (step, theirs) = (step_of(&one, "step"), step_of(&other, "theirs"));
        step.try_grow(300).expect("within the most");
        theirs.try_grow(600).expect("within the most");
        assert_eq!((one.own().held(), other.own().held(), all.reserved(), one.env().memory_pool.reserved()), (300, 600, 900, 900));
        // Refused as the reader's count refuses, in its words, and nothing more is counted for it.
        let refused = step.try_grow(200).expect_err("more than the most was given");
        assert!(matches!(refused, DataFusionError::ResourcesExhausted(_)) && !LetGo::said(&refused), "{refused}");
        let refused = refused.to_string();
        assert!(refused.contains("200 more bytes of memory were asked for step"), "{refused}");
        assert_eq!((one.own().held(), all.reserved()), (300, 900));
        // What those words say of the step and of every question's, where each is a figure of its own.
        {
            let all = Arc::new(Watched::over(Arc::new(datafusion::execution::memory_pool::GreedyMemoryPool::new(4 << 20))));
            let (one, other) = (Mine::of(all.clone(), &env, gone.clone()), Mine::of(all.clone(), &env, gone.clone()));
            let (step, theirs) = (step_of(&one, "step"), step_of(&other, "theirs"));
            step.try_grow(1 << 20).expect("within the most");
            theirs.try_grow(2 << 20).expect("within the most");
            let refused = step.try_grow(2 << 20).expect_err("more than the most was given").to_string();
            assert!(refused.contains("2097152 more bytes of memory were asked for step, which holds 1 MiB") && refused.contains("they may hold 4 MiB and hold 3 MiB"), "{refused}");
        }
        step.shrink(100);
        step.grow(50);
        assert_eq!((one.own().held(), other.own().held(), all.reserved(), all.peak(), gone.held()), (250, 600, 850, 900, 0));
        // Let go of, a question is refused what it asks for, as that and not as one for which there was no room,
        // and what it holds is on its way back until its steps have ended.
        drop(one);
        assert_eq!((gone.held(), all.reserved()), (250, 850));
        let refused = step.try_grow(1).expect_err("a question let go of was given more");
        assert!(LetGo::said(&refused) && !matches!(refused.find_root(), DataFusionError::ResourcesExhausted(_) | DataFusionError::Execution(_)), "{refused}");
        assert!(LetGo::said(&refused.context("a step")) && !LetGo::said(&DataFusionError::Execution("another".into())));
        // Were an asker told it, it is the reader's failure: not the asker's doing, and not a want of memory.
        let told = crate::Unanswered::of(DataFusionError::External(Box::new(LetGo)).context("a step"));
        assert!(matches!(&told, crate::Unanswered::Failed(said) if said.to_string().contains("the reader has let go of the question")), "{told:?}");
        step.try_grow(0).expect("nothing was asked for");
        // What a step takes without asking is counted still: it is not refused.
        step.grow(30);
        assert_eq!((gone.held(), all.reserved()), (280, 880));
        theirs.try_grow(100).expect("within the most");
        drop(step);
        assert_eq!((gone.held(), all.reserved()), (0, 700));
        // One that holds nothing when it is let go of, and that nothing else holds, is not kept count of.
        drop(theirs);
        drop(other);
        assert_eq!((gone.held(), all.reserved(), gone.let_go().len()), (0, 0, 0));
        assert_eq!(gone.waited(), Waited { replies: 0, seconds: 0.0, not_back: 0 });
    }

    /// A step of the question `mine` is of that does `work` on a thread of
    /// its own, where a test's gate may hold it.
    fn on_its_own<T: Send + 'static>(step: MemoryReservation, work: impl FnOnce(MemoryReservation) -> T + Send + 'static) -> std::thread::JoinHandle<T> {
        std::thread::spawn(move || work(step))
    }

    // What holds which assert here. The order of the two counts is held by
    // the pairs of counts (what a step asks for is counted to its question
    // while the reader's count holds none of it) and by the refusal (a
    // step that asks across the let-go is not given memory). That the reply
    // is waiting while the step asks is NOT held by the order alone: the
    // step that asks is registered, and the wait holds for a registered
    // step whatever it is counted to hold. No case can be made where the
    // order alone holds the wait: nothing asks that is not registered with
    // this count (a hold is made of a registration, a registration is
    // counted before it is passed on, and it ends only after its last hold
    // has freed what it held), so wherever the question's count is above
    // nothing for an asking, a step is registered as well. The test of a
    // step that holds nothing holds the wait's part; this one the order's.
    #[tokio::test(start_paused = true)]
    async fn what_a_step_asks_for_as_the_reader_lets_go_is_refused_or_waited_for() {
        let (all, gone, env) = counted_over();
        // A step has asked, and what it asks for is counted to its
        // question: the reader lets go before the step has looked. The
        // wait finds what the step asks for, and holds for it also when
        // nothing else is held; the step finds that the reader has let go,
        // is refused, and what was counted for it is taken back.
        {
            let mine = Mine::of(all.clone(), &env, gone.clone());
            let own = mine.own();
            let held = step_of(&mine, "held");
            held.try_grow(100).expect("within the most");
            own.asking.counted.shut();
            let asking = on_its_own(step_of(&mine, "late"), |late| late.try_grow(300));
            own.asking.counted.come(2);
            let mut reply = std::pin::pin!(mine.back(None));
            assert!(futures::poll!(reply.as_mut()).is_pending() && own.was_let_go());
            drop(held);
            assert!(futures::poll!(reply.as_mut()).is_pending(), "the reply did not wait for what a step was asking for");
            assert_eq!((own.held(), all.reserved()), (300, 0));
            own.asking.counted.open();
            let refused = asking.join().expect("the step").expect_err("a step was given memory after the reader had let go of its question");
            assert!(LetGo::said(&refused), "{refused}");
            reply.await;
            assert_eq!((own.held(), all.reserved(), gone.waited().replies), (0, 0, 1));
        }
        // A step has looked, and the reader had not let go: it lets go
        // before the reader's count is asked. The step is given what it
        // asked for, as it would have been a moment earlier, and the wait
        // holds until that is back: it is not given behind the reply.
        {
            let mine = Mine::of(all.clone(), &env, gone.clone());
            let own = mine.own();
            own.asking.looked.shut();
            let asking = on_its_own(step_of(&mine, "late"), |late| late.try_grow(300).map(|()| late));
            own.asking.looked.come(1);
            let mut reply = std::pin::pin!(mine.back(None));
            assert!(futures::poll!(reply.as_mut()).is_pending());
            assert_eq!((own.held(), all.reserved()), (300, 0), "what a step asks for was not counted to its question before the reader's count was asked");
            own.asking.looked.open();
            let late = asking.join().expect("the step").expect("asked before the reader let go");
            assert_eq!((own.held(), all.reserved()), (300, 300));
            assert!(futures::poll!(reply.as_mut()).is_pending());
            drop(late);
            reply.await;
            assert_eq!((own.held(), all.reserved(), gone.waited().replies), (0, 0, 2));
        }
        // The same, and the reader's count refuses: what was counted to
        // the question for the asking is taken back, and the wait that saw
        // it ends.
        {
            let other = Mine::of(all.clone(), &env, gone.clone());
            let theirs = step_of(&other, "theirs");
            theirs.try_grow(900).expect("within the most");
            let mine = Mine::of(all.clone(), &env, gone.clone());
            let own = mine.own();
            own.asking.looked.shut();
            let asking = on_its_own(step_of(&mine, "late"), |late| late.try_grow(300));
            own.asking.looked.come(1);
            let mut reply = std::pin::pin!(mine.back(None));
            assert!(futures::poll!(reply.as_mut()).is_pending());
            assert_eq!((own.held(), all.reserved()), (300, 900));
            own.asking.looked.open();
            let refused = asking.join().expect("the step").expect_err("more than the most was given");
            assert!(matches!(refused, DataFusionError::ResourcesExhausted(_)) && !LetGo::said(&refused), "{refused}");
            reply.await;
            assert_eq!((own.held(), all.reserved(), gone.waited().replies), (0, 900, 3));
        }
        assert_eq!(gone.waited().not_back, 0);
    }

    #[test]
    fn the_questions_count_is_never_less_than_its_part_of_the_readers() {
        let (all, gone, env) = counted_over();
        let mine = Mine::of(all.clone(), &env, gone.clone());
        let own = mine.own();
        // Taken without asking: counted to the question before the reader's count has it.
        own.asking.counted.shut();
        let taking = on_its_own(step_of(&mine, "step"), |step| {
            step.grow(200);
            step
        });
        own.asking.counted.come(1);
        assert_eq!((own.held(), all.reserved()), (200, 0));
        own.asking.counted.open();
        let step = taking.join().expect("the step");
        assert_eq!((own.held(), all.reserved()), (200, 200));
        // Given back: out of the reader's count before it is out of the question's.
        own.asking.back.shut();
        let giving = on_its_own(step, |step| {
            step.shrink(150);
            step
        });
        own.asking.back.come(1);
        assert_eq!((own.held(), all.reserved()), (200, 50));
        own.asking.back.open();
        // And so at its end, which frees what it holds still.
        let step = giving.join().expect("the step");
        assert_eq!((own.held(), all.reserved()), (50, 50));
        own.asking.back.shut();
        let ending = on_its_own(step, drop);
        own.asking.back.come(2);
        assert_eq!((own.held(), all.reserved()), (50, 0));
        own.asking.back.open();
        ending.join().expect("the step");
        assert_eq!((own.held(), all.reserved()), (0, 0));
    }

    #[tokio::test(start_paused = true)]
    async fn a_reply_waits_for_a_step_that_holds_nothing_and_may_yet_take() {
        let (all, gone, env) = counted_over();
        let seconds = std::time::Duration::from_secs;
        let began = tokio::time::Instant::now();
        // A step that holds nothing when the reader lets go: one that has
        // handed on what it held, or has taken nothing yet. The reply
        // waits for it.
        let mine = Mine::of(all.clone(), &env, gone.clone());
        let step = step_of(&mine, "step");
        {
            let mut reply = std::pin::pin!(mine.back(None));
            assert!(futures::poll!(reply.as_mut()).is_pending(), "the reply did not wait for a step that holds nothing");
            // It takes without asking, which no count refuses, also of a
            // question let go of: that is not behind the reply either.
            step.grow(200);
            assert_eq!((mine.own().held(), all.reserved()), (200, 200));
            assert!(futures::poll!(reply.as_mut()).is_pending());
            // Nothing is held again, and the step is there still.
            step.free();
            assert!(futures::poll!(reply.as_mut()).is_pending());
            drop(step);
            reply.await;
        }
        assert_eq!((began.elapsed().as_secs(), all.reserved(), gone.waited().replies, gone.waited().not_back), (0, 0, 1, 0));
        // A step that does not end holds no reply longer than one may be
        // held: the wait is as long as it was, and a question that holds
        // nothing is not counted with those whose memory was not back.
        let mine = Mine::of(all.clone(), &env, gone.clone());
        let (step, second) = (step_of(&mine, "step"), step_of(&mine, "second"));
        assert!(mine.own().told().is_empty());
        mine.back(None).await;
        assert_eq!((began.elapsed().as_secs(), gone.waited().replies, gone.waited().not_back), (BACK_WITHIN.as_secs(), 2, 0));
        // The log says what the wait was for, and how many steps.
        assert_eq!(mine.own().told(), ["the reply to a question waited 30.0 s for steps of the question that hold no memory and may yet take some (2 registered still), and waits no longer: the question's tasks have not ended"]);
        // Nor past the question's own time: and the log says steps there
        // too, not memory the question does not hold.
        let other = Mine::of(all.clone(), &env, gone.clone());
        let theirs = step_of(&other, "theirs");
        other.back(Some(tokio::time::Instant::now() + seconds(2))).await;
        assert_eq!((began.elapsed().as_secs(), gone.waited().replies, gone.waited().not_back), (BACK_WITHIN.as_secs() + 2, 3, 0));
        assert_eq!(other.own().told(), ["the reply to a question waited 2.0 s for steps of the question that hold no memory and may yet take some (1 registered still), until the question's own time was over: its asker is told, and what they take is on its way back (0 more such went unsaid before this one)"]);
        // A question begun again for a table that moved on waits so for
        // the steps of its reading before, and the log says which it was.
        let again = Mine::of(all.clone(), &env, gone.clone());
        let before = step_of(&again, "before");
        again.back_before_again().await;
        assert_eq!((began.elapsed().as_secs(), gone.waited().replies, gone.waited().not_back), (2 * BACK_WITHIN.as_secs() + 2, 4, 0));
        assert_eq!(
            again.own().told(),
            ["a question begun again for a table that moved on waited 30.0 s for steps of its reading before that hold no memory and may yet take some (1 registered still), and waits no longer: the question's tasks have not ended"]
        );
        drop((before, theirs, second));
        // The first of them is kept count of for as long as its step is
        // registered, however long after its reply stopped waiting: a look
        // after the bound does not let go of it, and what the step then
        // takes without asking is on its way back, and is said once not to
        // be back, at whatever look sees it.
        assert_eq!((gone.held(), gone.let_go().len(), all.reserved()), (0, 1, 0));
        step.grow(300);
        assert_eq!((gone.held(), all.reserved(), gone.waited().not_back), (300, 300, 1));
        assert_eq!((gone.held(), gone.waited().not_back), (300, 1));
        // Until the step ends: then nothing is kept count of.
        drop(step);
        assert_eq!((gone.held(), gone.let_go().len(), all.reserved(), gone.waited().not_back), (0, 0, 0, 1));
        // A reply that waits for memory says memory, by either end, and
        // under a MiB says it in KiB: what is held is not said to be none.
        assert!(its_time_over(1.5, 300, 2).contains("for the 1 KiB of memory the question holds still"));
        assert!(Wait::Reply.no_longer(30.0, 5000).contains("for the 5 KiB of memory the question holds still"));
        assert!(Wait::Again.no_longer(30.0, 3 << 10).contains("for the 3 KiB of memory its reading before holds still"));
        assert_eq!((held_as(1), held_as(1 << 20), held_as((1 << 20) - 1), held_as(5 << 30)), ("1 KiB".to_string(), "1 MiB".to_string(), "1024 KiB".to_string(), "5120 MiB".to_string()));
        assert_eq!(its_time_over(1.5, 3 << 20, 2), "the reply to a question waited 1.5 s for the 3 MiB of memory the question holds still, until the question's own time was over: its asker is told, and what it holds is on its way back");
    }

    #[tokio::test(start_paused = true)]
    async fn a_reply_waits_for_what_its_question_holds_and_no_longer_than_it_may() {
        let (all, gone, env) = counted_over();
        let seconds = std::time::Duration::from_secs;
        let began = tokio::time::Instant::now();
        // Nothing held: nothing waited for.
        Mine::of(all.clone(), &env, gone.clone()).back(None).await;
        assert_eq!((began.elapsed(), gone.waited().replies), (seconds(0), 0));
        // Held by a task that ends three seconds on, as the tasks of a question let go of end after it.
        let first = Mine::of(all.clone(), &env, gone.clone());
        let step = step_of(&first, "step");
        step.try_grow(600).expect("within the most");
        let ending = tokio::spawn(async move {
            tokio::time::sleep(seconds(3)).await;
            drop(step);
        });
        first.back(None).await;
        ending.await.unwrap();
        let waited = gone.waited();
        assert_eq!((began.elapsed().as_secs(), first.own().held(), all.reserved(), waited.replies, waited.not_back), (3, 0, 0, 1, 0));
        assert!((waited.seconds - 3.0).abs() < 0.1, "{waited:?}");
        drop(first);
        // No longer than the question's own time, which is not a question that holds memory too long.
        let timed = Mine::of(all.clone(), &env, gone.clone());
        let step = step_of(&timed, "timed");
        step.try_grow(400).expect("within the most");
        let began = tokio::time::Instant::now();
        timed.back(Some(began + seconds(2))).await;
        assert_eq!((began.elapsed().as_secs(), gone.waited().replies, gone.waited().not_back, gone.held()), (2, 2, 0, 400));
        // And not twice for the same question.
        timed.back(None).await;
        assert_eq!((began.elapsed().as_secs(), gone.waited().replies), (2, 2));
        drop((timed, step));
        // A question whose time is over already has no wait, and none is counted.
        let over = Mine::of(all.clone(), &env, gone.clone());
        let step = step_of(&over, "over");
        step.try_grow(200).expect("within the most");
        let began = tokio::time::Instant::now();
        over.back(Some(began)).await;
        let waited = gone.waited();
        assert_eq!((began.elapsed(), waited.replies, waited.not_back, gone.held()), (seconds(0), 2, 0, 200));
        assert!((waited.seconds - 5.0).abs() < 0.1, "{waited:?}");
        drop((over, step));
        // A wait let go of in the middle is gone on with by whoever asks next: one reply's wait, for as long as both were.
        let twice = Mine::of(all.clone(), &env, gone.clone());
        let step = step_of(&twice, "twice");
        step.try_grow(300).expect("within the most");
        let began = tokio::time::Instant::now();
        assert!(tokio::time::timeout(seconds(1), twice.back(None)).await.is_err());
        assert_eq!((gone.waited().replies, twice.own().held()), (3, 300));
        let ending = tokio::spawn(async move {
            tokio::time::sleep(seconds(4)).await;
            drop(step);
        });
        twice.back(None).await;
        ending.await.unwrap();
        let waited = gone.waited();
        assert_eq!((began.elapsed().as_secs(), waited.replies, waited.not_back, twice.own().held()), (5, 3, 0, 0));
        assert!((waited.seconds - 10.0).abs() < 0.1, "{waited:?}");
        drop(twice);
        // Held by what does not end: as long as a reply waits, and the wait is given up and said to be, once.
        let stuck = Mine::of(all.clone(), &env, gone.clone());
        let step = step_of(&stuck, "stuck");
        step.try_grow(100).expect("within the most");
        let began = tokio::time::Instant::now();
        stuck.back(None).await;
        assert_eq!((began.elapsed().as_secs(), gone.waited().replies, gone.waited().not_back), (BACK_WITHIN.as_secs(), 4, 1));
        // What it holds still is counted as on its way back until it is given back, and is not said again by a look.
        tokio::time::sleep(seconds(60)).await;
        assert_eq!((gone.held(), all.reserved(), gone.waited().not_back), (100, 100, 1));
        drop((stuck, step));
        assert_eq!((gone.held(), all.reserved(), gone.waited().not_back), (0, 0, 1));
    }

    #[tokio::test(start_paused = true)]
    async fn a_wait_asked_for_again_is_counted_from_the_first_and_none_is_for_an_asker_who_has_gone() {
        let (all, gone, env) = counted_over();
        let seconds = std::time::Duration::from_secs;
        // Held by what does not end, and waited for by a caller that lets go of the wait each second and asks
        // again: as long as one wait may be, counted from the first, and said once.
        let stuck = Mine::of(all.clone(), &env, gone.clone());
        let step = step_of(&stuck, "stuck");
        step.try_grow(100).expect("within the most");
        let began = tokio::time::Instant::now();
        let mut let_go = 0;
        while tokio::time::timeout(seconds(1), stuck.back(None)).await.is_err() {
            let_go += 1;
            assert!(let_go <= BACK_WITHIN.as_secs(), "the wait was begun anew each time it was asked for");
        }
        let waited = gone.waited();
        assert_eq!((began.elapsed().as_secs(), waited.replies, waited.not_back), (BACK_WITHIN.as_secs(), 1, 1), "let go of {let_go} times");
        assert!(let_go >= BACK_WITHIN.as_secs() - 1 && (waited.seconds - BACK_WITHIN.as_secs_f64()).abs() < 0.1, "let go of {let_go} times: {waited:?}");
        // And not waited for again.
        stuck.back(None).await;
        assert_eq!((began.elapsed().as_secs(), gone.waited().replies), (BACK_WITHIN.as_secs(), 1));
        drop((stuck, step));
        // An asker who has gone has no reply to hold: nothing waits, and no wait is counted.
        let leave = Arc::<Leave>::default();
        leave.gone();
        let began = tokio::time::Instant::now();
        let held = leaving(leave, async {
            let mine = Mine::of(all.clone(), &env, gone.clone());
            let step = step_of(&mine, "held");
            step.grow(200);
            mine.back(None).await;
            (mine, step)
        })
        .await;
        assert_eq!((began.elapsed(), gone.waited().replies, gone.held()), (seconds(0), 1, 200));
        drop(held);
    }

    #[tokio::test(start_paused = true)]
    async fn what_a_question_let_go_of_holds_too_long_is_said_once_by_whoever_looks() {
        let (all, gone, env) = counted_over();
        let seconds = std::time::Duration::from_secs;
        // Let go of with no reply that waits, as one out of time is, and held by tasks that do not end.
        let timed = Mine::of(all.clone(), &env, gone.clone());
        let step = step_of(&timed, "timed");
        step.try_grow(300).expect("within the most");
        drop(timed);
        tokio::time::sleep(BACK_WITHIN - seconds(1)).await;
        assert_eq!((gone.held(), gone.waited().not_back), (300, 0));
        tokio::time::sleep(seconds(1)).await;
        assert_eq!((gone.held(), gone.waited().not_back), (300, 1));
        assert_eq!((gone.held(), gone.waited().not_back), (300, 1));
        // A question that begins looks too.
        let gone_from = Mine::of(all.clone(), &env, gone.clone());
        let theirs = step_of(&gone_from, "theirs");
        theirs.try_grow(200).expect("within the most");
        drop(gone_from);
        tokio::time::sleep(BACK_WITHIN + seconds(5)).await;
        assert_eq!(gone.waited().not_back, 1);
        let begins = Mine::of(all.clone(), &env, gone.clone());
        assert_eq!((gone.waited().not_back, gone.let_go().len()), (2, 2));
        // Given back at last, they are kept count of no longer; nor is one that holds nothing so long after.
        let held = begins.own();
        drop((step, theirs, begins));
        assert_eq!((gone.held(), gone.let_go().len(), all.reserved()), (0, 1, 0));
        tokio::time::sleep(BACK_WITHIN).await;
        assert_eq!((gone.held(), gone.let_go().len(), held.held()), (0, 0, 0));
        assert_eq!(gone.waited(), Waited { replies: 0, seconds: 0.0, not_back: 2 });
    }

    #[tokio::test(start_paused = true)]
    async fn a_reply_cut_by_its_questions_time_is_said_once_a_second_and_the_next_says_how_many_were_not() {
        let (all, gone, env) = counted_over();
        let (seconds, tenth) = (std::time::Duration::from_secs, std::time::Duration::from_millis(100));
        // A reply that waits for a step until its question's time is over,
        // a tenth of a second on: what the log is told of it.
        let cut = |holding: usize| {
            let mine = Mine::of(all.clone(), &env, gone.clone());
            let step = step_of(&mine, "step");
            step.grow(holding);
            async move {
                mine.back(Some(tokio::time::Instant::now() + tenth)).await;
                drop(step);
                mine.own().told()
            }
        };
        let for_steps = |unsaid: usize| format!("the reply to a question waited 0.1 s for steps of the question that hold no memory and may yet take some (1 registered still), until the question's own time was over: its asker is told, and what they take is on its way back ({unsaid} more such went unsaid before this one)");
        let for_memory = |unsaid: usize| format!("the reply to a question waited 0.1 s for the 2 KiB of memory the question holds still, until the question's own time was over: its asker is told, and what it holds is on its way back ({unsaid} more such went unsaid before this one)");
        // The first is said; those of the same second are not.
        assert_eq!(cut(0).await, [for_steps(0)]);
        assert!(cut(0).await.is_empty() && cut(0).await.is_empty(), "said more than once in a second");
        // One that waited for memory is counted apart: it is said in that
        // same second, and has none unsaid before it.
        assert_eq!(cut(2000).await, [for_memory(0)]);
        assert!(cut(2000).await.is_empty());
        // A second on, each says how many of its own kind went unsaid.
        tokio::time::sleep(seconds(1)).await;
        assert_eq!(cut(0).await, [for_steps(2)]);
        assert_eq!(cut(2000).await, [for_memory(1)]);
        // The count itself: said, unsaid and counted, said with the count.
        let seldom = Seldom::default();
        assert_eq!(seldom.line("a").as_deref(), Some("a (0 more such went unsaid before this one)"));
        assert_eq!((seldom.line("b"), seldom.line("c")), (None, None));
        tokio::time::sleep(seconds(1)).await;
        assert_eq!(seldom.line("d").as_deref(), Some("d (2 more such went unsaid before this one)"));
        assert_eq!(gone.waited().not_back, 0);
    }

    /// The asking of a reader past its mark asks for ALL that waits, what
    /// was freed this moment too, which is what a question that failed
    /// has just let go of. 256 MiB taken from the allocator by hand (the
    /// tests' own allocator is the system's), written and freed, and
    /// [`give_back`] called at once: the allocator says it has given most
    /// of them back. Asked for what has come due it would give none of
    /// them back for a second.
    ///
    /// Asked again where it gave back too little, for half a second at
    /// the most: the allocator lets one thread at a time go through its
    /// arenas, a thread that ends goes through them whatever is due (the
    /// threads of the tests beside this one end all the time), and an
    /// asking that comes in that moment passes them over.
    #[test]
    fn the_asking_of_a_reader_past_its_mark_has_the_allocator_give_back_what_was_freed_this_moment() {
        use std::alloc::{GlobalAlloc, Layout};
        let from_system = mimalloc::MiMalloc;
        let layout = Layout::from_size_align(1 << 20, 8).unwrap();
        let blocks: Vec<usize> = (0..256)
            .map(|_| unsafe {
                let block = from_system.alloc(layout);
                assert!(!block.is_null());
                std::ptr::write_bytes(block, 1, 1 << 20);
                block as usize
            })
            .collect();
        let before = siglake::heap::given_back_bytes();
        for block in blocks {
            unsafe { from_system.dealloc(block as *mut u8, layout) };
        }
        let (freed, mut given) = (std::time::Instant::now(), 0);
        while freed.elapsed() < std::time::Duration::from_millis(500) {
            give_back();
            given = siglake::heap::given_back_bytes().saturating_sub(before);
            if given >= 128 << 20 {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        assert!(given >= 128 << 20, "asked as a reader past its mark asks, the allocator gave back {given} bytes of 256 MiB freed that moment");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_reader_past_its_mark_has_its_allocator_give_back_before_a_question_is_told_it_failed() {
        use std::sync::atomic::{AtomicBool, AtomicU64};
        // What the process holds, how often the allocator was asked, and a
        // gate the asking is held at. The allocator hands on what was
        // freed: the process holds 100 after it.
        static HELD: AtomicU64 = AtomicU64::new(0);
        static ASKED: AtomicU64 = AtomicU64::new(0);
        static OPEN: AtomicBool = AtomicBool::new(true);
        static GIVES: AtomicBool = AtomicBool::new(true);
        // The time the askings go by: the test's own, which moves only
        // when the test moves it, so that no case waits for a real second
        // or fails for one that passed.
        static MILLIS: AtomicU64 = AtomicU64::new(0);
        static BEGAN: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
        fn clock() -> std::time::Instant {
            *BEGAN.get_or_init(std::time::Instant::now) + std::time::Duration::from_millis(MILLIS.load(SeqCst))
        }
        let later = |millis: u64| {
            MILLIS.fetch_add(millis, SeqCst);
        };
        let every = Full::EVERY.as_millis() as u64;
        fn held() -> u64 {
            HELD.load(SeqCst)
        }
        fn give() {
            ASKED.fetch_add(1, SeqCst);
            while !OPEN.load(SeqCst) {
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            if GIVES.load(SeqCst) {
                HELD.store(100, SeqCst);
            }
        }
        // The gate is open when the test ends, however it ends: a runtime
        // waits at its end for an asking that is under way.
        struct Opened;
        impl Drop for Opened {
            fn drop(&mut self) {
                OPEN.store(true, SeqCst);
            }
        }
        let _opened = Opened;
        let asked = |times: u64| async move {
            let began = std::time::Instant::now();
            while ASKED.load(SeqCst) < times {
                assert!(began.elapsed() < std::time::Duration::from_secs(10), "the allocator was not asked");
                tokio::task::yield_now().await;
            }
        };
        let (all, _, env) = counted_over();
        let gone = Arc::new(Gone { full: Full::past(1000, held, give, clock), ..Gone::default() });
        let failed = |no_later| {
            let mine = Mine::of(all.clone(), &env, gone.clone());
            async move { mine.back(no_later).await }
        };
        // Under the mark, and at it: nothing is asked of the allocator.
        for under in [900, 1000] {
            HELD.store(under, SeqCst);
            failed(None).await;
            assert_eq!((ASKED.load(SeqCst), held()), (0, under));
        }
        // Past it: asked once, and the reply is made when the process is
        // under the mark again.
        HELD.store(5000, SeqCst);
        failed(None).await;
        assert_eq!((ASKED.load(SeqCst), held()), (1, 100));
        // Replies that fail together wait for one asking and none makes
        // another, though the allocator had nothing to give back and the
        // process is past the mark still after it: the reader holds what
        // its questions do.
        later(2 * every);
        HELD.store(5000, SeqCst);
        GIVES.store(false, SeqCst);
        OPEN.store(false, SeqCst);
        let mut together = std::pin::pin!(futures::future::join_all((0..5).map(|_| failed(None))));
        assert!(futures::poll!(together.as_mut()).is_pending());
        asked(2).await;
        assert!(futures::poll!(together.as_mut()).is_pending(), "a reply did not wait for the allocator");
        OPEN.store(true, SeqCst);
        together.await;
        assert_eq!((ASKED.load(SeqCst), held()), (2, 5000), "replies that failed together did not wait for one asking of the allocator");
        // Nor is it asked for one that fails within the second after,
        // and that reply is not held.
        failed(None).await;
        later(every - 1);
        failed(None).await;
        assert_eq!((ASKED.load(SeqCst), held()), (2, 5000));
        // A second after that asking ended, the reader past its mark
        // still, it is asked again.
        later(1);
        failed(None).await;
        assert_eq!((ASKED.load(SeqCst), held()), (3, 5000), "a second after an asking ended the allocator was not asked again");
        // And where the asking takes longer than the askings are apart:
        // those who waited for it find it just done, whatever it took, so
        // no reply waits for more than one.
        later(2 * every);
        OPEN.store(false, SeqCst);
        let mut together = std::pin::pin!(futures::future::join_all((0..5).map(|_| failed(None))));
        assert!(futures::poll!(together.as_mut()).is_pending());
        asked(4).await;
        later(every + 100);
        OPEN.store(true, SeqCst);
        together.await;
        assert_eq!((ASKED.load(SeqCst), held()), (4, 5000), "a reply waited for more than one asking of the allocator");
        GIVES.store(true, SeqCst);
        // No reply waits for it past its question's own time: the asking
        // goes on to its end, and the next waits for that and makes none.
        later(2 * every);
        OPEN.store(false, SeqCst);
        let its_time = tokio::time::Instant::now() + std::time::Duration::from_millis(30);
        let told = tokio::time::timeout(std::time::Duration::from_secs(10), failed(Some(its_time))).await;
        assert!(told.is_ok(), "a reply waited for the allocator past its question's own time");
        asked(5).await;
        assert_eq!((ASKED.load(SeqCst), held()), (5, 5000));
        let mut next = std::pin::pin!(failed(None));
        assert!(futures::poll!(next.as_mut()).is_pending());
        OPEN.store(true, SeqCst);
        next.await;
        assert_eq!((ASKED.load(SeqCst), held()), (5, 100));
        // A reader with no mark asks nothing, whatever it holds; nor does
        // one whose asker has gone.
        HELD.store(5000, SeqCst);
        later(2 * every);
        Mine::of(all.clone(), &env, Arc::new(Gone { full: Full::past(0, held, give, clock), ..Gone::default() })).back(None).await;
        let leave = Arc::new(Leave::default());
        leave.gone();
        leaving(leave, failed(None)).await;
        assert_eq!((ASKED.load(SeqCst), held()), (5, 5000));
    }

    #[tokio::test]
    async fn what_a_tables_indexes_hold_is_counted_to_the_question_the_task_works_for() {
        let (all, gone, env) = counted_over();
        let table: Arc<dyn MemoryPool> = all.clone();
        let mine = Mine::of(all.clone(), &env, gone);
        // On a task of no question: the table's own count.
        let room = MemoryConsumer::new("index").register(&room_of(&table));
        room.try_grow(100).expect("within the most");
        assert_eq!((mine.own().held(), all.reserved()), (0, 100));
        // On one that works for a question, a task of its own among them.
        let asked = tokio::spawn(counted(Some(mine.own()), {
            let table = table.clone();
            async move {
                let room = MemoryConsumer::new("index").register(&room_of(&table));
                room.try_grow(200).map(|()| room)
            }
        }));
        let theirs = asked.await.unwrap().expect("within the most");
        assert_eq!((mine.own().held(), all.reserved()), (200, 300));
        let none = counted(None, async { MemoryConsumer::new("index").register(&room_of(&table)) }).await;
        none.try_grow(50).expect("within the most");
        assert_eq!((mine.own().held(), all.reserved()), (200, 350));
        drop((room, theirs, none));
        assert_eq!((mine.own().held(), all.reserved()), (0, 0));
    }

    #[tokio::test]
    async fn what_is_run_while_a_plan_is_made_is_counted_to_the_question_the_session_is_of() {
        use datafusion::execution::runtime_env::RuntimeEnv;
        use datafusion::execution::session_state::SessionStateBuilder;
        let (all, gone, env) = counted_over();
        let mine = Mine::of(all.clone(), &env, gone);
        // The reader's own: every question's count, and no one question's.
        let readers = Arc::new(RuntimeEnv { memory_pool: all.clone(), disk_manager: env.disk_manager.clone(), cache_manager: env.cache_manager.clone(), object_store_registry: env.object_store_registry.clone() });
        let mut config = datafusion::execution::config::SessionConfig::new();
        config.set_extension(mine.own());
        let state = SessionStateBuilder::new().with_config(config).with_runtime_env(readers.clone()).build();
        // What the session makes for whoever asks is held by no one else, and is given the question's count.
        let task = task_of(&state);
        let step = MemoryConsumer::new("a count").register(task.memory_pool());
        step.try_grow(300).expect("within the most");
        assert_eq!((mine.own().held(), all.reserved()), (300, 300));
        // One that is held elsewhere as well is not handed on as it is.
        let held = state.task_ctx();
        let task = of_question(held.clone(), mine.own());
        assert!(!Arc::ptr_eq(&task, &held) && task.session_id() == held.session_id());
        let other = MemoryConsumer::new("another count").register(task.memory_pool());
        other.try_grow(200).expect("within the most");
        assert_eq!((mine.own().held(), all.reserved()), (500, 500));
        // A session of no question: the reader's own.
        let state = SessionStateBuilder::new().with_runtime_env(readers).build();
        let unowned = MemoryConsumer::new("no question's").register(task_of(&state).memory_pool());
        unowned.try_grow(100).expect("within the most");
        assert_eq!((mine.own().held(), all.reserved()), (500, 600));
        drop((step, other, unowned));
        assert_eq!((mine.own().held(), all.reserved()), (0, 0));
    }

    /// Work begun for a request says what its question reads its tables
    /// by, and whoever began the work lets go of that with the work, at
    /// once and whatever of the question is run or not.
    #[tokio::test]
    async fn work_let_go_of_lets_go_of_what_its_question_reads_at_once() {
        use crate::parquet_io::{RoomShare, ScanRoom};
        let room = ScanRoom::of(64 << 10);
        let (share, other): (Arc<RoomShare>, Arc<RoomShare>) = Default::default();
        let leave = Arc::<Leave>::default();
        // The work says what its question reads by, as the reader does
        // where a question begins. Another question holds all the room,
        // and a row group of this one waits for some.
        leaving(leave.clone(), async { reads_for(&share, Some(&room)) }).await;
        let reading = share.reading();
        assert!(!reading.is_gone());
        let held = room.take_of(room.most(), &other, &other.reading()).await.unwrap();
        let passed = tokio::spawn({
            let (room, share, reading) = (room.clone(), share.clone(), reading.clone());
            async move { room.take_of(4 << 10, &share, &reading).await.is_none() }
        });
        while room.free_and_waiting().1 == 0 {
            tokio::task::yield_now().await;
        }
        // The work is let go of: the reading of the question's plan is
        // gone and its row group out of the line, with nothing of the
        // question run since.
        leave.gone();
        assert!(reading.is_gone());
        assert_eq!(room.free_and_waiting().1, 0);
        assert!(passed.await.unwrap());
        // A plan made for the question after that is of a reading that
        // is gone,
        share.plans_again();
        assert!(share.reading().is_gone());
        // and so is the plan of a question the work begins after it.
        let late: Arc<RoomShare> = Arc::default();
        leaving(leave.clone(), async { reads_for(&late, Some(&room)) }).await;
        assert!(late.reading().is_gone());
        // A question that is no request's work is none of this.
        let asked_by_none: Arc<RoomShare> = Arc::default();
        reads_for(&asked_by_none, Some(&room));
        assert!(!asked_by_none.reading().is_gone());
        drop(held);
        assert_eq!(room.free_and_waiting(), (room.most(), 0));
    }

    #[tokio::test]
    async fn work_let_go_of_lets_go_of_its_question_at_once() {
        let (all, gone, env) = counted_over();
        let leave = Arc::<Leave>::default();
        assert!(!left());
        let (mine, step) = leaving(leave.clone(), async {
            let mine = Mine::of(all.clone(), &env, gone.clone());
            let step = step_of(&mine, "step");
            step.try_grow(600).expect("within the most");
            assert!(!left());
            (mine, step)
        })
        .await;
        // Under way: what it holds is not on its way back.
        step.try_grow(100).expect("within the most");
        assert_eq!((gone.held(), all.reserved()), (0, 700));
        // Its asker gone: the question is given no more from then, before the task it is on has been ended.
        leave.gone();
        assert!(step.try_grow(1).is_err_and(|refused| LetGo::said(&refused)));
        assert_eq!((gone.held(), all.reserved()), (700, 700));
        // A question begun for the same work after that, as one begun again for a table that had moved on,
        // is let go of from its start; and the work can tell that it has been let go of.
        let (again, more) = leaving(leave.clone(), async {
            let again = Mine::of(all.clone(), &env, gone.clone());
            let more = step_of(&again, "more");
            assert!(left());
            (again, more)
        })
        .await;
        assert!(more.try_grow(1).is_err_and(|refused| LetGo::said(&refused)));
        more.grow(50);
        drop(again);
        assert_eq!((gone.held(), all.reserved()), (750, 750));
        drop((mine, step, more));
        leave.gone();
        assert_eq!((gone.held(), all.reserved()), (0, 0));
        // Work of no request has no one to let go of it.
        assert!(!left());
    }

    #[tokio::test(start_paused = true)]
    async fn the_wait_before_a_question_is_begun_again_is_counted_with_the_replies_and_said_as_itself() {
        let (all, gone, env) = counted_over();
        let seconds = std::time::Duration::from_secs;
        // A reading that is not kept, and a task of it that ends two seconds on with what it holds.
        let before = Mine::of(all.clone(), &env, gone.clone());
        let step = step_of(&before, "step");
        step.try_grow(600).expect("within the most");
        let ending = tokio::spawn(async move {
            tokio::time::sleep(seconds(2)).await;
            drop(step);
        });
        let began = tokio::time::Instant::now();
        before.back_before_again().await;
        ending.await.unwrap();
        let waited = gone.waited();
        assert_eq!((began.elapsed().as_secs(), before.own().held(), waited.replies, waited.not_back), (2, 0, 1, 0));
        drop(before);
        // One whose task does not end is waited for as long as a reply waits and no longer, and is one that
        // was not back.
        let stuck = Mine::of(all.clone(), &env, gone.clone());
        let step = step_of(&stuck, "step");
        step.try_grow(600).expect("within the most");
        let began = tokio::time::Instant::now();
        stuck.back_before_again().await;
        let waited = gone.waited();
        assert_eq!((began.elapsed().as_secs(), waited.replies, waited.not_back), (BACK_WITHIN.as_secs(), 2, 1));
        drop(step);
        // The log says which wait it was.
        let (reply, again) = (Wait::Reply.no_longer(30.0, 4 << 20), Wait::Again.no_longer(30.0, 4 << 20));
        assert!(reply.starts_with("the reply to a question waited 30.0 s for the 4 MiB"), "{reply}");
        assert!(again.starts_with("a question begun again for a table that moved on waited 30.0 s before it began again, for the 4 MiB") && !again.contains("reply"), "{again}");
    }

    /// What a step of a plan does with a batch that comes to it after the
    /// reader has let go of its question, as DataFusion 56.0.0 has it. A
    /// question let go of is refused whatever it asks for, and a step that
    /// may write to a disk answers a refusal by writing: so on a reader
    /// with no most, the only one whose questions have a disk, a step
    /// writes after the let-go, until the question's tasks have ended. A
    /// sort with one batch in hand, which is all this test gives it,
    /// writes that batch and is then refused; a repartition writes each
    /// batch it is refused room for and hands it on from the disk. With no
    /// disk, as on a reader with a most, nothing is written, and each ends
    /// with the error of a write that cannot be made, which says that
    /// memory is exhausted.
    #[tokio::test]
    async fn a_step_that_may_write_to_a_disk_writes_what_it_is_refused_room_for_after_the_reader_let_go() {
        use datafusion::arrow::array::Int64Array;
        use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
        use datafusion::arrow::record_batch::RecordBatch;
        use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
        use datafusion::execution::memory_pool::UnboundedMemoryPool;
        use datafusion::execution::runtime_env::RuntimeEnvBuilder;
        use datafusion::execution::{SendableRecordBatchStream, TaskContext};
        use datafusion::physical_expr::expressions::col;
        use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
        use datafusion::physical_plan::repartition::RepartitionExec;
        use datafusion::physical_plan::sorts::sort::SortExec;
        use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
        use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
        use datafusion::physical_plan::{ExecutionPlan, Partitioning};
        use futures::StreamExt;

        /// Batches handed on as the test gives them, and how often the
        /// step that reads them has asked for one.
        #[derive(Debug)]
        struct Fed {
            schema: SchemaRef,
            batches: std::sync::Mutex<Option<tokio::sync::mpsc::UnboundedReceiver<RecordBatch>>>,
            asked: Arc<AtomicUsize>,
        }
        impl PartitionStream for Fed {
            fn schema(&self) -> &SchemaRef {
                &self.schema
            }
            fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
                let batches = self.batches.lock().unwrap().take().expect("read once");
                let handed = futures::stream::unfold((batches, self.asked.clone()), |(mut batches, asked)| async move {
                    asked.fetch_add(1, Relaxed);
                    let batch = batches.recv().await?;
                    Some((Ok::<_, DataFusionError>(batch), (batches, asked)))
                });
                Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), handed))
            }
        }
        // 2 MiB of numbers to a batch, in no order.
        const ROWS: usize = 1 << 18;
        let schema: SchemaRef = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
        let batch = |from: i64| RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from_iter_values((0..ROWS as i64).map(|n| (n * 7919 + from) % 1_000_003)))]).unwrap();
        for (disk, sorted) in [(true, true), (true, false), (false, true), (false, false)] {
            let env = match disk {
                true => RuntimeEnvBuilder::new().build().unwrap(),
                false => RuntimeEnvBuilder::new().with_disk_manager_builder(DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled)).build().unwrap(),
            };
            let all: Arc<dyn MemoryPool> = Arc::new(Watched::over(Arc::new(UnboundedMemoryPool::default())));
            let mine = Mine::of(all.clone(), &env, Arc::default());
            let (feed, batches) = tokio::sync::mpsc::unbounded_channel();
            let asked = Arc::new(AtomicUsize::new(0));
            let fed: Arc<dyn PartitionStream> = Arc::new(Fed { schema: schema.clone(), batches: std::sync::Mutex::new(Some(batches)), asked: asked.clone() });
            let read: Arc<dyn ExecutionPlan> = Arc::new(StreamingTableExec::try_new(schema.clone(), vec![fed], None, Vec::<LexOrdering>::new(), false, None).unwrap());
            let n = col("n", &schema).unwrap();
            let (step, parts): (Arc<dyn ExecutionPlan>, usize) = match sorted {
                true => (Arc::new(SortExec::new(LexOrdering::new([PhysicalSortExpr::new_default(n)]).unwrap(), read)), 1),
                false => (Arc::new(RepartitionExec::try_new(read, Partitioning::Hash(vec![n], 2)).unwrap()), 2),
            };
            let task = Arc::new(TaskContext::default().with_runtime(mine.env()));
            let reading: Vec<_> = (0..parts)
                .map(|part| {
                    let mut rows = step.execute(part, task.clone()).unwrap();
                    tokio::spawn(async move {
                        let mut read = 0;
                        while let Some(batch) = rows.next().await {
                            read += batch?.num_rows();
                        }
                        Ok::<usize, DataFusionError>(read)
                    })
                })
                .collect();
            let written = |step: &Arc<dyn ExecutionPlan>| step.metrics().map_or((0, 0), |metrics| (metrics.spill_count().unwrap_or(0), metrics.spilled_rows().unwrap_or(0)));
            // The step has its first batch in hand when it asks for the next: nothing is written for it.
            feed.send(batch(0)).unwrap();
            let since = std::time::Instant::now();
            while asked.load(Relaxed) < 2 {
                assert!(since.elapsed() < std::time::Duration::from_secs(20), "disk {disk}, sorted {sorted}: the step asked for {} batches", asked.load(Relaxed));
                tokio::task::yield_now().await;
            }
            assert_eq!(written(&step), (0, 0), "disk {disk}, sorted {sorted}: written before the reader let go");
            // The reader lets go of the question, and one more batch comes to the step.
            mine.own().let_go();
            feed.send(batch(1)).unwrap();
            drop(feed);
            let mut read = Vec::new();
            for reading in reading {
                read.push(reading.await.unwrap());
            }
            let (files, rows) = written(&step);
            let what = format!("disk {disk}, sorted {sorted}: {files} files of {rows} rows written after the reader let go, and what was read of each part: {read:?}");
            eprintln!("{what}");
            match (disk, sorted) {
                // A sort writes what it held, the first batch, and is refused room for the one that came.
                (true, true) => assert!(files == 1 && rows == ROWS && read[0].is_err(), "{what}"),
                // A repartition writes what it is refused room for, the batch that came, a file for each part
                // it hands on to, and the rows are read back from there: none is lost.
                (true, false) => assert!(files == 2 && rows == ROWS && read.iter().map(|read| *read.as_ref().unwrap_or(&0)).sum::<usize>() == 2 * ROWS, "{what}"),
                // With no disk nothing is written, and the step ends with a refusal, which it words as memory
                // exhausted: by its kind what a question out of memory is told.
                (false, _) => assert!((files, rows) == (0, 0) && read.iter().any(|read| matches!(read, Err(refused) if matches!(refused.find_root(), DataFusionError::ResourcesExhausted(_)))), "{what}"),
            }
            drop((step, task));
            // What the step's own tasks held is given back as they are ended.
            let since = std::time::Instant::now();
            while mine.own().held() > 0 && since.elapsed() < std::time::Duration::from_secs(20) {
                tokio::task::yield_now().await;
            }
            assert_eq!(mine.own().held(), 0, "disk {disk}, sorted {sorted}");
        }
    }

    #[test]
    fn a_question_is_let_go_of_where_whoever_held_those_let_go_of_failed() {
        let (all, gone, env) = counted_over();
        // A failure with the questions let go of in hand, and one with a request's question.
        let (failing, leave) = (gone.clone(), Arc::<Leave>::default());
        let leaving = leave.clone();
        let failed = std::thread::spawn(move || {
            let (_still, _question) = (failing.still.lock().unwrap(), leaving.question.lock().unwrap());
            panic!("a failure made for a test");
        });
        assert!(failed.join().is_err() && gone.still.is_poisoned() && leave.question.is_poisoned());
        // A question is let go of all the same, wherever that is: where it ends, and where its asker goes.
        let mine = Mine::of(all.clone(), &env, gone.clone());
        let step = step_of(&mine, "step");
        step.try_grow(100).expect("within the most");
        assert!(!leave.question(&mine.own()));
        leave.gone();
        assert!(step.try_grow(1).is_err_and(|refused| LetGo::said(&refused)));
        drop(mine);
        assert_eq!((gone.held(), gone.let_go().len()), (100, 1));
        drop(step);
        assert_eq!((gone.held(), gone.let_go().len(), all.reserved()), (0, 0, 0));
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
    fn past_the_mark_the_next_question_is_refused_too_for_as_long_as_the_process_holds_what_it_does() {
        use datafusion::execution::memory_pool::GreedyMemoryPool;
        static HELD: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        fn held() -> u64 {
            HELD.load(Relaxed)
        }
        let watched = Arc::new(Watched::watching(Arc::new(GreedyMemoryPool::new(1000)), 5000, held));
        let (gone, env) = (Arc::<Gone>::default(), datafusion::execution::runtime_env::RuntimeEnv::default());
        // A question is given what it may hold while the process holds less than the mark,
        HELD.store(4000, Relaxed);
        let first = Mine::of(watched.clone(), &env, gone.clone());
        let step = step_of(&first, "first");
        step.try_grow(600).expect("within the most");
        // is refused once the process holds more, and gives back what it held: counted, that is back at once.
        HELD.store(6000, Relaxed);
        std::thread::sleep(Memory::EVERY * 2);
        assert!(step.try_grow(100).is_err());
        drop((step, first));
        assert_eq!((watched.reserved(), gone.held(), watched.full()), (0, 0, (5000, 1)));
        // What the process holds is not what is counted: it is the allocator's to give back to the machine, and
        // the mark goes by it. While it is more than the mark, a question that holds nothing is refused the
        // first thing it asks for, with nothing held by any question; and so is every one after it.
        for refusals in 2..5 {
            let next = Mine::of(watched.clone(), &env, gone.clone());
            let step = step_of(&next, "next");
            let refused = step.try_grow(1).expect_err("more was given past the mark");
            assert!(matches!(refused, DataFusionError::ResourcesExhausted(_)) && !LetGo::said(&refused), "{refused}");
            assert!(refused.to_string().contains("asked for next, which holds 0 MiB, and no question is given more while the reader holds what it does"), "{refused}");
            assert_eq!((watched.reserved(), next.own().held(), watched.full()), (0, 0, (5000, refusals)));
        }
        // Until the process holds no more than the mark, as the reading says a hundredth of a second on.
        HELD.store(5000, Relaxed);
        std::thread::sleep(Memory::EVERY * 2);
        let next = Mine::of(watched.clone(), &env, gone.clone());
        let step = step_of(&next, "next");
        step.try_grow(600).expect("within the most");
        assert_eq!((watched.reserved(), next.own().held(), watched.full(), gone.waited()), (600, 600, (5000, 4), Waited { replies: 0, seconds: 0.0, not_back: 0 }));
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
