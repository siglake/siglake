//! The object store, with every read counted.
//!
//! Both the index lookups and DataFusion's Parquet reads go through this, so
//! the requests and bytes a query cost are one pair of numbers.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::ops::Range;
use std::sync::atomic::{AtomicI64, AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetRange, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta, ObjectStore, ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult,
    Result,
};

/// Requests made and bytes asked for since the process started.
#[derive(Debug, Default)]
pub struct Reads {
    pub gets: AtomicU64,
    pub bytes: AtomicU64,
    /// Time from sending a request to its response's headers, summed.
    pub wait_ns: AtomicU64,
    /// Requests whose headers took longer than each of [`SLOW_MS`].
    pub slow: [AtomicU64; SLOW_MS.len()],
    /// Time from a ranged read's headers to the end of its body, summed,
    /// and the bodies that took longer than each of [`SLOW_MS`].
    pub body_ns: AtomicU64,
    pub slow_body: [AtomicU64; SLOW_MS.len()],
    /// The longest a body went without a byte arriving, since
    /// [`Reads::take_longest_gap`].
    pub longest_gap_ns: AtomicU64,
    /// Reads sent a second time because the first was slow, and how many of
    /// those the second finished first. Each is also in `gets`.
    pub second: AtomicU64,
    pub second_won: AtomicU64,
    /// Time ranged reads waited their turn to be sent, summed, when reads
    /// are paced.
    pub pace_ns: AtomicU64,
    /// Time a pace stood still with reads waiting at it, summed: its task
    /// came to give them their times later than the pace's first burst
    /// makes up for ([`Pace`]), as on threads that are all busy.
    pub pace_late_ns: AtomicU64,
    /// The most askers that had reads waiting at one pace at once
    /// ([`Asking`]), those that say nothing being one.
    pub pace_questions_most: AtomicU64,
    /// Reads sent because as much as a pace lets by had been given past
    /// their questions' first reads to questions that came to wait later
    /// ([`PASSED`]): every read chosen so ([`Paced::turn`]), whether or
    /// not its question had by then had least as well.
    pub pace_passed: AtomicU64,
    /// The runtime the questions are answered on, where the reader has
    /// said ([`crate::Engine::answers_on`]): what works for every
    /// question's reads runs there, on whichever runtime a read came
    /// from ([`Pace`]).
    pub home: std::sync::OnceLock<tokio::runtime::Handle>,
    /// For a test of what waits at the paces: each pace that counts here.
    #[cfg(test)]
    paces: Mutex<Vec<std::sync::Weak<Pace>>>,
    /// Ranges answered from memory, see [`Slices`], and their bytes. None
    /// of them is in `gets` or `bytes`.
    pub kept_reads: AtomicU64,
    pub kept_bytes: AtomicU64,
    /// Each ranged read since [`Reads::take_listed`], for looking into what
    /// a question waited for: listed only when the reader is started with
    /// SIGLAKE_LIST_READS=1.
    pub listed: Mutex<Vec<Listed>>,
}

/// One ranged read as [`Reads::listed`] holds it.
#[derive(Clone, Copy, Debug)]
pub struct Listed {
    pub bytes: u64,
    /// When it was sent, in microseconds since the first read listed.
    pub sent_us: u64,
    /// From there to the end of its body.
    pub took_us: u64,
    /// When it was sent a second time, if it was, in microseconds after the
    /// first, and whether the second finished first.
    pub second_us: Option<u64>,
    pub second_won: bool,
}

/// Whether ranged reads are listed, and what their times are counted from.
fn listing() -> Option<Instant> {
    static LISTING: std::sync::OnceLock<Option<Instant>> = std::sync::OnceLock::new();
    *LISTING.get_or_init(|| std::env::var("SIGLAKE_LIST_READS").is_ok_and(|v| v == "1").then(Instant::now))
}

/// The waits a request is counted as slow beyond, in milliseconds. A query
/// that makes hundreds of requests takes as long as its slowest chain of
/// them, so the few slow ones decide its time.
pub const SLOW_MS: [u64; 4] = [50, 100, 200, 400];

impl Reads {
    pub fn snapshot(&self) -> (u64, u64) {
        (self.gets.load(Relaxed), self.bytes.load(Relaxed))
    }

    pub fn take_longest_gap(&self) -> u64 {
        self.longest_gap_ns.swap(0, Relaxed)
    }

    /// The scans' reads that wait in the lines of the paces and have a
    /// turn there: those of a reading that was let go of, and those whose
    /// asker has stopped waiting, are in the line until their turn comes
    /// and are passed then ([`Pace`]), and are not among these.
    #[cfg(test)]
    pub(crate) fn scans_reads_with_a_turn(&self) -> usize {
        let paces = self.paces.lock().expect("paces");
        let with_a_turn = |pace: Arc<Pace>| {
            let line = pace.line.lock().expect("pace");
            let reads = line.waiting.iter().flat_map(|asks| asks.reads.iter());
            reads.filter(|read| read.reading.is_some() && !read.gone()).count()
        };
        paces.iter().filter_map(std::sync::Weak::upgrade).map(with_a_turn).sum()
    }

    /// For a test: the paces send nothing for `time` from now, as after
    /// a read of that much of each: what comes to them waits in line.
    #[cfg(test)]
    pub(crate) fn paces_stand(&self, time: Duration) {
        let at = tokio::time::Instant::now() + time;
        for pace in self.paces.lock().expect("paces").iter().filter_map(std::sync::Weak::upgrade) {
            let mut line = pace.line.lock().expect("pace");
            line.at = line.at.max(at);
        }
    }

    pub fn take_listed(&self) -> Vec<Listed> {
        std::mem::take(&mut *self.listed.lock().expect("listed reads"))
    }

    fn count(total: &AtomicU64, slow: &[AtomicU64; SLOW_MS.len()], took: Duration) {
        total.fetch_add(took.as_nanos() as u64, Relaxed);
        for (limit, count) in SLOW_MS.iter().zip(slow) {
            if took.as_millis() as u64 > *limit {
                count.fetch_add(1, Relaxed);
            }
        }
    }
}

/// What questions have read of objects that never change, kept in memory
/// for the questions after them: the exact byte ranges, by object and range.
/// A data file or an index file is written once under a name of its own, so
/// a range of one is the same bytes for as long as the name exists. When
/// what is kept passes the budget, the ranges unused longest are let go.
///
/// What is kept is memory of its own, of the range's size: a range cut from
/// a longer read would hold the whole read in memory for as long as it is
/// kept, counted as its own bytes only, so it is kept as a copy.
///
/// Quickwit's searcher keeps the same: its `storage_cache` holds exact
/// slices of split files in memory, 1500 MB of them unless told otherwise.
#[derive(Debug)]
pub struct Slices {
    limit: u64,
    reads: Arc<Reads>,
    kept: Mutex<Kept>,
}

#[derive(Debug, Default)]
struct Kept {
    bytes: u64,
    /// Every use of a range takes the next turn, and the range whose turn
    /// is longest ago is the first to go.
    turn: u64,
    by_object: HashMap<Arc<str>, HashMap<(u64, u64), (Bytes, u64)>>,
    by_turn: BTreeMap<u64, (Arc<str>, u64, u64)>,
}

/// What a kept range is counted as taking beside its bytes.
const SLICE_OVERHEAD: u64 = 96;

impl Slices {
    pub fn new(limit: u64, reads: Arc<Reads>) -> Self {
        Slices { limit, reads, kept: Mutex::default() }
    }

    /// How many ranges are kept, and what they are counted as taking.
    pub fn held(&self) -> (usize, u64) {
        let kept = self.kept.lock().expect("kept ranges");
        (kept.by_turn.len(), kept.bytes)
    }

    /// Keep none of them.
    pub(crate) fn let_go(&self) {
        let kept = std::mem::take(&mut *self.kept.lock().expect("kept ranges"));
        drop(kept);
    }

    fn get(&self, object: &str, range: &Range<u64>) -> Option<Bytes> {
        let mut kept = self.kept.lock().expect("kept ranges");
        let kept = &mut *kept;
        let name = kept.by_object.get_key_value(object)?.0.clone();
        let (bytes, turn) = kept.by_object.get_mut(object)?.get_mut(&(range.start, range.end))?;
        kept.by_turn.remove(turn);
        kept.turn += 1;
        *turn = kept.turn;
        kept.by_turn.insert(kept.turn, (name, range.start, range.end));
        self.reads.kept_reads.fetch_add(1, Relaxed);
        self.reads.kept_bytes.fetch_add(bytes.len() as u64, Relaxed);
        Some(bytes.clone())
    }

    /// Keep `bytes` as `range` of `object`: as they are where `whole` says
    /// they are all of the memory they were read into, and as a copy
    /// otherwise.
    fn keep(&self, object: &str, range: &Range<u64>, bytes: &Bytes, whole: bool) {
        let size = bytes.len() as u64 + SLICE_OVERHEAD;
        if size > self.limit {
            return;
        }
        let bytes = match whole {
            true => bytes.clone(),
            false => {
                // Nothing is copied that is kept already.
                let kept = self.kept.lock().expect("kept ranges");
                if kept.by_object.get(object).is_some_and(|ranges| ranges.contains_key(&(range.start, range.end))) {
                    return;
                }
                drop(kept);
                Bytes::copy_from_slice(bytes)
            }
        };
        let mut kept = self.kept.lock().expect("kept ranges");
        let kept = &mut *kept;
        let name = match kept.by_object.get_key_value(object) {
            Some((name, _)) => name.clone(),
            None => Arc::from(object),
        };
        let ranges = kept.by_object.entry(name.clone()).or_default();
        if ranges.contains_key(&(range.start, range.end)) {
            return;
        }
        kept.turn += 1;
        ranges.insert((range.start, range.end), (bytes, kept.turn));
        kept.by_turn.insert(kept.turn, (name, range.start, range.end));
        kept.bytes += size;
        while kept.bytes > self.limit {
            let Some((_, (name, start, end))) = kept.by_turn.pop_first() else { break };
            let Some(ranges) = kept.by_object.get_mut(&name) else { continue };
            if let Some((gone, _)) = ranges.remove(&(start, end)) {
                kept.bytes -= gone.len() as u64 + SLICE_OVERHEAD;
            }
            if ranges.is_empty() {
                kept.by_object.remove(&name);
            }
        }
    }

    /// What the object at `location` in `store` is kept under: its store
    /// as well as its path there. Two tables in two buckets may each have
    /// an object at the one path, and what is kept of one is not the
    /// other's.
    pub(crate) fn object(store: &dyn ObjectStore, location: &Path) -> String {
        format!("{store}\n{location}")
    }

    /// The bytes of `range` of `object` ([`Slices::object`]), when they are kept.
    pub(crate) fn kept(&self, object: &str, range: &Range<u64>) -> Option<Bytes> {
        self.get(object, range)
    }

    /// Keep `bytes` as `range` of `object`, for a reader that reads the
    /// store its own way: as they are where `whole` says they are all of
    /// the memory they were read into, and as a copy otherwise.
    pub(crate) fn hold(&self, object: &str, range: &Range<u64>, bytes: &Bytes, whole: bool) {
        self.keep(object, range, bytes, whole)
    }

    /// `ranges` of the object at `location`, each from memory when it is
    /// kept. The others are read from `store`, neighbours within `gap`
    /// bytes of each other in one request, and those `keep` says yes to, by
    /// their place in `ranges`, are kept.
    pub async fn read(&self, store: &dyn ObjectStore, location: &Path, ranges: &[Range<u64>], gap: u64, keep: impl Fn(usize) -> bool) -> Result<Vec<Bytes>> {
        let object = Slices::object(store, location);
        let object: &str = &object;
        let mut out: Vec<Option<Bytes>> = ranges.iter().map(|range| self.get(object, range)).collect();
        // The others in file order, so that neighbours are read together.
        let mut missing: Vec<usize> = (0..ranges.len()).filter(|i| out[*i].is_none()).collect();
        if missing.is_empty() {
            return Ok(out.into_iter().flatten().collect());
        }
        missing.sort_by_key(|i| ranges[*i].start);
        let wanted: Vec<Range<u64>> = missing.iter().map(|i| ranges[*i].clone()).collect();
        let fetched = read_ranges(&wanted, |range| store.get_range(location, range), gap).await?;
        // A range cut from a longer read holds the whole read in memory for
        // as long as it is kept, and the ranges of one read are not let go
        // together: one of a few bytes that is used again and again would
        // hold a megabyte. So such a range is kept as a copy of its own,
        // and only a range that was a read by itself is kept as it came.
        let reads: HashSet<(u64, u64)> = merged_ranges(&wanted, gap, READ_BYTES).into_iter().map(|read| (read.start, read.end)).collect();
        for (i, bytes) in missing.into_iter().zip(fetched) {
            if keep(i) {
                self.keep(object, &ranges[i], &bytes, reads.contains(&(ranges[i].start, ranges[i].end)));
            }
            out[i] = Some(bytes);
        }
        Ok(out.into_iter().flatten().collect())
    }
}

/// Requests [`read_ranges`] has out at once for one object, unless
/// [`ranges_at_once`] has said otherwise.
static RANGES_AT_ONCE: AtomicUsize = AtomicUsize::new(64);

/// Have [`read_ranges`] keep `n` requests out at once for one object.
pub fn ranges_at_once(n: usize) {
    RANGES_AT_ONCE.store(n.max(1), Relaxed);
}

/// About the most one request of [`read_ranges`] asks for: neighbours that
/// would make a longer read are asked for apart, side by side. One request
/// brings a megabyte in about the time its first byte takes to come, and
/// eight megabytes in several times that.
pub(crate) const READ_BYTES: u64 = 1 << 20;

/// `ranges` of one object, neighbours within `gap` bytes of each other read
/// in one request by `fetch`: `object_store::coalesce_ranges` with more
/// requests out at once and none much longer than [`READ_BYTES`]. That one
/// keeps ten out, so a question that wants a hundred dictionary blocks of
/// one index waited ten rounds of requests for what one round brings, and
/// it reads a run of neighbours in one request however long the run is.
pub(crate) async fn read_ranges<F, Fut>(ranges: &[Range<u64>], fetch: F, gap: u64) -> Result<Vec<Bytes>>
where
    F: FnMut(Range<u64>) -> Fut,
    Fut: std::future::Future<Output = Result<Bytes>>,
{
    let reads = merged_ranges(ranges, gap, READ_BYTES);
    let read: Vec<Bytes> = futures::stream::iter(reads.iter().cloned()).map(fetch).buffered(RANGES_AT_ONCE.load(Relaxed)).try_collect().await?;
    Ok(ranges
        .iter()
        .map(|range| {
            // The read a range lies in is the last that starts at or before it.
            let i = reads.partition_point(|read| read.start <= range.start) - 1;
            let (from, bytes) = (reads[i].start, &read[i]);
            bytes.slice(((range.start - from) as usize).min(bytes.len())..((range.end - from) as usize).min(bytes.len()))
        })
        .collect())
}

/// The reads that cover `ranges`, a gap of up to `gap` bytes between two of
/// them read through, and a range that would make a read longer than `most`
/// bytes starting a read of its own unless it overlaps the one before: in
/// order, none overlapping the next, each range whole in one of them.
fn merged_ranges(ranges: &[Range<u64>], gap: u64, most: u64) -> Vec<Range<u64>> {
    let mut sorted: Vec<Range<u64>> = ranges.to_vec();
    sorted.sort_unstable_by_key(|range| range.start);
    let mut reads: Vec<Range<u64>> = Vec::with_capacity(sorted.len());
    for range in sorted {
        match reads.last_mut() {
            Some(last) if range.start < last.end || (range.start <= last.end.saturating_add(gap) && range.end - last.start <= most) => last.end = last.end.max(range.end),
            _ => reads.push(range),
        }
    }
    reads
}

/// What a second request takes from the allowance, and what each read adds
/// to it: one read in ten may be sent twice.
const SECOND_COSTS: i64 = 100;
const READ_EARNS: i64 = 10;
/// The most the allowance holds: second requests that may go out at once
/// after a quiet spell. Where a slow read is told from recent reads
/// ([`Sooner`]) it holds more: a question that sends a thousand reads at
/// once has a hundred of them past what nine in ten took, and with twenty
/// second requests to share the slowest went without (three of
/// Hippodrome's questions took half as long again).
const ALLOWANCE_MAX: i64 = 20 * SECOND_COSTS;
const ALLOWANCE_MAX_SOONER: i64 = 100 * SECOND_COSTS;
/// The bytes of a read that earn it a millisecond more before it is sent
/// again: a long body is not a slow one.
const BYTES_A_MS: u64 = 64 << 10;

/// The recent ranged reads a slow one is told from, and how many of them
/// there must be before they say anything.
const RECENT: usize = 256;
const RECENT_MIN: usize = 64;
/// Reads that ended this long ago are counted in though others are still
/// out: a reader that is never without a read out still learns.
const WAVE_LONGEST: Duration = Duration::from_secs(2);
/// A read is not sent again sooner than this, however fast the store.
const SOONEST: Duration = Duration::from_millis(5);

/// Tells a slow read from what recent reads took: one that has taken longer
/// than `percent` in a hundred of them did, and a quarter longer than the
/// usual one. S3's reads from the same region mostly end in 25 to 30 ms with
/// one in ten past 40, but another store, region or hour has other times,
/// and a wait fixed for one of them sends too many reads twice in another
/// or too few.
///
/// A question's reads go out together and the fastest of them end first.
/// Told from those, every read of the question still out would be a slow
/// one, and the second requests would be spent before the slowest reads
/// were known: with what reads took counted in as each ended, three of
/// Hippodrome's questions, of a thousand reads and more, took half as long
/// again. So what reads took is counted in when none is out, all of a wave
/// together.
#[derive(Debug)]
struct Sooner {
    percent: usize,
    /// Reads sent that have not ended.
    out: AtomicUsize,
    recent: Mutex<Recent>,
    /// The wait worked out last, in microseconds; 0 before there is one.
    after_us: AtomicU64,
}

#[derive(Debug, Default)]
struct Recent {
    /// What the last reads counted in took, and which of them the next
    /// replaces once there are [`RECENT`].
    times: Vec<u32>,
    next: usize,
    /// What the reads that have ended since took, and when the first of
    /// them ended.
    wave: Vec<u32>,
    since: Option<Instant>,
}

/// A read that is out: counted until it is dropped, ended or not.
struct Out<'a>(&'a Sooner);

impl Drop for Out<'_> {
    fn drop(&mut self) {
        let last = self.0.out.fetch_sub(1, Relaxed) == 1;
        self.0.count_in(last);
    }
}

impl Sooner {
    fn new(percent: u64) -> Self {
        Sooner { percent: percent.min(99) as usize, out: AtomicUsize::new(0), recent: Mutex::new(Recent::default()), after_us: AtomicU64::new(0) }
    }

    /// How long to wait for a read before it is sent again: `most` at most.
    fn after(&self, most: Duration) -> Duration {
        match self.after_us.load(Relaxed) {
            0 => most,
            us => Duration::from_micros(us).clamp(SOONEST.min(most), most),
        }
    }

    /// A read is sent.
    fn sent(&self) -> Out<'_> {
        self.out.fetch_add(1, Relaxed);
        Out(self)
    }

    /// A read took `took`, less what its bytes allowed it.
    fn note(&self, took: Duration) {
        let mut recent = self.recent.lock().expect("recent reads");
        recent.since.get_or_insert_with(Instant::now);
        recent.wave.push(took.as_micros().min(u128::from(u32::MAX)) as u32);
    }

    /// Count in what the reads that have ended took, if none is out
    /// (`quiet`) or they have waited long enough.
    fn count_in(&self, quiet: bool) {
        let mut recent = self.recent.lock().expect("recent reads");
        let Recent { times, next, wave, since } = &mut *recent;
        if wave.is_empty() || !(quiet || since.is_some_and(|since| since.elapsed() >= WAVE_LONGEST)) {
            return;
        }
        *since = None;
        if wave.len() >= RECENT {
            // More than are kept: as many of them, evenly from the fastest
            // to the slowest.
            wave.sort_unstable();
            times.clear();
            times.extend((0..RECENT).map(|i| wave[i * (wave.len() - 1) / (RECENT - 1)]));
            *next = 0;
        } else {
            for &took in wave.iter() {
                match times.len() < RECENT {
                    true => times.push(took),
                    false => {
                        times[*next] = took;
                        *next = (*next + 1) % RECENT;
                    }
                }
            }
        }
        wave.clear();
        if times.len() >= RECENT_MIN {
            let mut sorted = times.clone();
            sorted.sort_unstable();
            let usual = u64::from(sorted[sorted.len() / 2]);
            let slow = u64::from(sorted[(sorted.len() * self.percent / 100).min(sorted.len() - 1)]);
            self.after_us.store(slow.max(usual + usual / 4).max(1), Relaxed);
        }
    }
}

#[derive(Debug)]
pub struct Counted {
    inner: Arc<dyn ObjectStore>,
    reads: Arc<Reads>,
    /// A ranged read that has not finished after this long, and a
    /// millisecond more for each of [`BYTES_A_MS`], is sent again, and
    /// whichever finishes first is used. S3 finishes most reads in 25 ms;
    /// one in a hundred or so takes 100 ms or more to answer or stops part
    /// way through its body, and a query waits for the slowest of its
    /// hundreds. Never, when `None`.
    second_after: Option<Duration>,
    /// What second requests may still spend, so that a store slow for every
    /// read is not asked twice for all of them.
    allowance: AtomicI64,
    /// What a read adds to the allowance: [`READ_EARNS`] unless told.
    earns: i64,
    /// The most the allowance holds.
    most: i64,
    /// Sends a read again sooner than `second_after` where recent reads
    /// say it is slow already. `None`: after `second_after` always.
    sooner: Option<Sooner>,
    pace: Option<Arc<Pace>>,
    /// Ranged reads out at once, over every question: a read past so many
    /// waits for one of them to finish. `None`: as many as are asked for.
    gate: Option<Arc<tokio::sync::Semaphore>>,
    /// As many again for what parts of other readers' questions read where
    /// they are answered ([`crate::home`]): one that is being read when
    /// the threads of the parts are all in long turns keeps its place
    /// until they are not.
    gate_of_parts: Option<Arc<tokio::sync::Semaphore>>,
}

/// A table's store as one question's scan reads it: each read says whose
/// it is ([`crate::lanes::Question`]), and is counted to it, paced as its
/// kind of question is, and nothing else of it is changed.
#[derive(Debug)]
pub struct Asking {
    inner: Arc<dyn ObjectStore>,
    question: Arc<crate::lanes::Question>,
}

impl Asking {
    pub fn new(inner: Arc<dyn ObjectStore>, question: Arc<crate::lanes::Question>) -> Self {
        Asking { inner, question }
    }
}

impl fmt::Display for Asking {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "asking({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for Asking {
    async fn put_opts(&self, location: &Path, payload: PutPayload, opts: PutOptions) -> Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(&self, location: &Path, opts: PutMultipartOptions) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, mut options: GetOptions) -> Result<GetResult> {
        options.extensions.insert(self.question.clone());
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(&self, locations: BoxStream<'static, Result<Path>>) -> BoxStream<'static, Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// A table's store as the scans of one reading of a question's plan read
/// it ([`crate::parquet_io::Reading`]): each read says which reading it is
/// of, and has no turn at the pace once that is let go of ([`Pace`]).
/// Nothing else of it is changed, and it is named as the store it reads,
/// for what is kept of an object is kept under its store's name
/// ([`Slices::object`]).
#[derive(Debug)]
pub struct Scanning {
    inner: Arc<dyn ObjectStore>,
    reading: Arc<crate::parquet_io::Reading>,
}

impl Scanning {
    pub fn new(inner: Arc<dyn ObjectStore>, reading: Arc<crate::parquet_io::Reading>) -> Self {
        Scanning { inner, reading }
    }
}

impl fmt::Display for Scanning {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.inner)
    }
}

#[async_trait]
impl ObjectStore for Scanning {
    async fn put_opts(&self, location: &Path, payload: PutPayload, opts: PutOptions) -> Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(&self, location: &Path, opts: PutMultipartOptions) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, mut options: GetOptions) -> Result<GetResult> {
        options.extensions.insert(self.reading.clone());
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(&self, locations: BoxStream<'static, Result<Path>>) -> BoxStream<'static, Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// Sends ranged reads no faster than so many bytes a second, after a first
/// burst.
///
/// A question about a hundred files asks for all its postings in the same
/// millisecond, and the store answers every request at once: tens of
/// megabytes arrive faster than the machine's network allowance lets in, the
/// packets over it are dropped, and a read whose last packets were among
/// them stands still for a fifth of a second before they are sent again.
/// Asked for at the rate the machine can take, the same bytes arrive sooner.
///
/// The reads are given their times in the order they come while those
/// times are near ([`AHEAD`]). Past that they wait, and the next given
/// its time is a read of the question that has had least, in bytes
/// ([`Asking`], [`Paced::turn`]): a question that asks for gigabytes at
/// once, as a search of long text does for each row group it has room for
/// and a question answered through an index does while its plan is made,
/// has seconds of reads waiting, and in one line a read of a megabyte for
/// another question of the same table waited behind them all. With a read
/// of each question in turn, whatever its size, it waited behind one read
/// of each such question for every read of its own: a search's reads are
/// tens of megabytes, and a question of three dozen reads of tens of
/// kilobytes waited three dozen rounds of them. The bytes asked of the
/// store in a second are the same.
///
/// The reads that wait are given their times by a task ([`Giving`]), one
/// for a pace while any wait. It runs on the runtime the questions are
/// answered on where the reader has said which that is ([`Reads::home`]),
/// and otherwise on the one a read first waited on: never on whichever
/// runtime's read happened to wait first where the reader knows better,
/// since that may be one whose threads are given the processor last, or
/// one that ends before the others. A task whose runtime ends, or that a
/// runtime will not run, gives every read that waits its time as it goes,
/// so none is left waiting for a task that is not there; the next that
/// waits has a task on a runtime that is.
///
/// A task that comes to give times later than the burst makes up for
/// leaves the pace unused for the time between, where each read once took
/// its own time as it came. That time is counted
/// ([`Reads::pace_late_ns`]) and is not made up. A read that comes could
/// give the waiting reads their times itself. That was measured, twice
/// each way, on a reader asked for more than it can do: it answered fewer
/// short questions, with about twice the reads under way at the store.
/// As that is read, the task run late on busy threads is the pace going
/// no faster than the threads take what was read, and the reads it holds
/// back wait here, where the question that has had least is sent its next
/// first, and not at the store, where none is.
///
/// A scan's read of a reading that was let go of ([`Scanning`]) has no
/// turn. The task it waits on is ended by a thread of the runtime it runs
/// on, when one next takes it, and until then the read would stand in the
/// line as one that waits and be given a time, which is the pace's bytes
/// for a read that is never sent. It is passed, as one whose asker has
/// stopped waiting is, and is not counted to its question; and one that
/// comes afterwards is turned away.
///
/// The pace's time is the runtime's ([`tokio::time::Instant`]): the
/// machine's, but where a test steps it.
#[derive(Debug)]
struct Pace {
    bytes_a_second: f64,
    /// How far behind now the line may fall: what may be asked for at once
    /// after a quiet spell, as time at the rate.
    burst: Duration,
    line: Mutex<Paced>,
    /// Its task was at home and is gone: home has ended.
    home_gone: std::sync::atomic::AtomicBool,
    reads: Arc<Reads>,
}

/// How far ahead of now reads are given their times as they come: past
/// it they wait their question's turn, so no question's reads are in the
/// way of another's for longer.
const AHEAD: Duration = Duration::from_millis(5);

/// What the pace sends in this long may be given, past a read that is its
/// question's first, to questions that came to wait after it was: then it
/// is the next ([`Paced::turn`]).
const PASSED: Duration = Duration::from_secs(1);

/// Of how many questions that are not waiting what they had is kept
/// ([`Paced::leaves`]).
const KEPT: usize = 64;

#[derive(Debug)]
struct Paced {
    /// When the bytes given a time so far have all had their turn.
    at: tokio::time::Instant,
    /// The questions that have reads waiting for a time ([`Asking`]; the
    /// reads that say nothing are one question's, 0), in the order they
    /// came to wait.
    waiting: Vec<Asks>,
    /// Whether a task is giving them their times ([`Giving::turns`]).
    turning: bool,
    /// The line's own count, in bytes: the most that a question had had
    /// before a read of it was sent, however that read was chosen
    /// ([`Paced::counts`]); and where one more was kept than may be, the
    /// least of what was kept, which is what a question had had with a
    /// read ([`Paced::leaves`]). It only rises. A question that comes for
    /// the first time has had this, and one that comes back no less
    /// ([`Paced::had`]).
    own: u64,
    /// The questions that are not waiting and had more than the line's
    /// own when they left, with what each had ([`Paced::leaves`]).
    left: Vec<(usize, u64)>,
    /// How many times a question has come to wait.
    came: u64,
    /// The bytes that may be given past a read ([`PASSED`]).
    may_pass: u64,
}

/// A question's reads that wait for their times, in the order they came.
#[derive(Debug)]
struct Asks {
    whose: usize,
    /// What it has had, in bytes, counted on from what it had when it
    /// came ([`Paced::had`]).
    had: u64,
    /// [`Paced::came`] when it came to wait,
    came: u64,
    /// and when the count of what is given past the first of `reads`
    /// began: when the question came, and at each read of it sent since.
    /// That is when the read came to be the first, but for one that is
    /// the first because no one waits for those before it any longer,
    /// which has theirs ([`Paced::turn`]). It tells which questions
    /// came to wait later than that and no more: two counts begun with
    /// no question come between them have the same.
    first_since: u64,
    /// What has been given since then to questions that came later.
    passed: u64,
    reads: std::collections::VecDeque<Waits>,
}

/// A read that waits for its time.
#[derive(Debug)]
struct Waits {
    bytes: u64,
    /// The reading it is of, where it is a scan's ([`Scanning`]).
    reading: Option<Arc<crate::parquet_io::Reading>>,
    /// One that is passed is told nothing, and hears that from this going.
    tell: tokio::sync::oneshot::Sender<tokio::time::Instant>,
}

impl Waits {
    /// Its asker has stopped waiting, or its reading was let go of.
    fn gone(&self) -> bool {
        self.tell.is_closed() || self.reading.as_ref().is_some_and(|reading| reading.is_gone())
    }
}

impl Paced {
    /// The time of a read of `bytes`, which is the next to be sent.
    fn next(&mut self, bytes: u64, now: tokio::time::Instant, pace: &Pace) -> tokio::time::Instant {
        let at = self.at.max(now.checked_sub(pace.burst).unwrap_or(now));
        self.at = at + Duration::from_secs_f64(bytes as f64 / pace.bytes_a_second);
        at
    }

    /// What the question `whose` has had as a read of it comes, to wait or
    /// to be sent as it comes: what it had when it left the line, where
    /// that is kept ([`Paced::leaves`]), and otherwise the line's own.
    ///
    /// So a question that comes for the first time is not counted as one
    /// that has had nothing, which every other would wait for until it
    /// had had all that they have. It is counted as having had the most
    /// that a question had had before a read of it was sent
    /// ([`Paced::counts`]). While each read sent is the first of the
    /// question that has had least, or is sent as it comes, that is no
    /// more than any question that waits has had: none of them is sent a
    /// read before the one that comes for having had less, and where
    /// each of them has had more it is the next.
    ///
    /// Two things put it behind questions that wait. A read sent for
    /// having been passed ([`Paced::turn`]) is counted as any is, and
    /// the line's own comes to what that read's question had had before
    /// it, which may be more than others that wait have had. The one
    /// that comes is counted as having had that, and is sent no read
    /// until each of those has had as much: for each of them no more
    /// than the read of the passed question that was sent before that
    /// one. At a megabyte a second that is two seconds, where that read
    /// was of three megabytes and the question that waits had been sent
    /// the megabyte that may be given past a read. And where the line's
    /// own was raised to the least of what was kept, for one kept more
    /// than may be ([`Paced::leaves`]), a question that waits with less
    /// than that is sent what brings it there before one that comes.
    fn had(&mut self, whose: usize) -> u64 {
        match self.left.iter().position(|(of, _)| *of == whose) {
            Some(kept) => self.left.swap_remove(kept).1,
            None => self.own,
        }
    }

    /// A read of `bytes` is given its time, of a question that had had
    /// `had`, however it was chosen: as the first of the question that
    /// had had least, as it came, or for having been passed
    /// ([`Paced::turn`]). The line's own count comes to `had` where it
    /// was less, and what is kept of a question that left is dropped
    /// where it is no more than that: the question would come back with
    /// the line's own in any case. What the question has had with this
    /// read.
    fn counts(&mut self, had: u64, bytes: u64) -> u64 {
        if had > self.own {
            self.own = had;
            self.left.retain(|(_, kept)| *kept > had);
        }
        had.saturating_add(bytes)
    }

    /// The question `whose` has no read waiting, and has had `had`. Where
    /// that is more than the line's own it is kept, and the question
    /// comes back with it ([`Paced::had`]). Dropped as the question left,
    /// a question that sends its reads one after another would come back
    /// each time as the one that has had least, in front of those that
    /// waited while it was sent what it has had: so a question gains
    /// nothing by leaving the line and coming back. What it had is more
    /// than the line's own by no more than its last read, however that
    /// was chosen: one sent for having been passed brings the line's own
    /// to what its question had had as any does ([`Paced::counts`]). It
    /// is dropped when the line's own comes to it.
    ///
    /// What is kept is so bounded: of the questions that wait, which are
    /// no more than are under way, and of no more than [`KEPT`] that do
    /// not. With one more, the line's own is raised to the least that is
    /// kept, which drops it. No question gains by that either: one that
    /// is dropped comes back with no less than it had, and one that
    /// comes for the first time with more than it would have come with.
    /// A question that waits with less than that is then sent what
    /// brings it there before one that comes for the first time
    /// ([`Paced::had`]), and nothing else is changed for those that wait.
    fn leaves(&mut self, whose: usize, had: u64) {
        if had <= self.own {
            return;
        }
        self.left.push((whose, had));
        if self.left.len() > KEPT {
            let least = self.left.iter().map(|(_, kept)| *kept).min().unwrap_or(had);
            self.own = least;
            self.left.retain(|(_, kept)| *kept > least);
        }
    }

    /// A read of `bytes` for `whose` is sent as it comes, none waiting
    /// ([`Pace::turn_of`]). It is counted to its question as one that
    /// waited is: the reads that come while the pace is behind by it wait
    /// for it, and its question has had it when they are put in order.
    fn sent(&mut self, whose: usize, bytes: u64) {
        let had = self.had(whose);
        let had = self.counts(had, bytes);
        self.leaves(whose, had);
    }

    /// `read` of the question `whose` comes to wait. How many questions
    /// wait with it.
    fn waits(&mut self, whose: usize, read: Waits) -> usize {
        match self.waiting.iter_mut().find(|asks| asks.whose == whose) {
            Some(asks) => asks.reads.push_back(read),
            None => {
                self.came += 1;
                let had = self.had(whose);
                self.waiting.push(Asks { whose, had, came: self.came, first_since: self.came, passed: 0, reads: [read].into() });
            }
        }
        self.waiting.len()
    }

    /// The read whose turn it is: the first of the question that has had
    /// least, in bytes ([`Asks::had`]); of those that have had the same,
    /// the one whose first read is the smaller, and then the one that
    /// came to wait first.
    ///
    /// It is the question that is counted, and what it has had, not what
    /// it asks for: a question's reads go in the order they came, and the
    /// first of them is sent in its question's turn whatever its size. A
    /// question that sends one large read after many small ones waits for
    /// it no longer than for a small one; what it waits is after it, for
    /// its next read, until each other that waits has had as much. The
    /// others wait that one read's time at the pace longer, and no more.
    ///
    /// Questions that come to wait one after another, each with little,
    /// would be let in front of a question that has had much for as long
    /// as they came. So what is given past a question's first read to
    /// questions that came to wait after it was the first is counted, and
    /// when that is what the pace sends in [`PASSED`], the read is the
    /// next, whatever its question has had ([`Reads::pace_passed`]). The
    /// questions that waited already when it came to be the first are
    /// not in that count: each of them is sent its reads before it only
    /// while it has had no more. And the count begins again when a read
    /// of the question is sent.
    ///
    /// It does not begin again where the question's first read is
    /// passed as one no one waits for: what was given past that one
    /// stays with the question, and the read behind it may be sent for
    /// having been passed when less than the pace sends in [`PASSED`]
    /// has been given past itself. Begun again there, the count would
    /// not come to that for a question whose first reads are let go of
    /// one after another, and a read of it that is waited for would
    /// wait up to as much longer for every one dropped: a read sent
    /// early is the safe side of the two.
    ///
    /// Of reads so passed at once the next is the one whose count began
    /// when the fewest questions had come to wait
    /// ([`Asks::first_since`]): the one passed longest, as far as that
    /// tells. Two whose counts began with no question come to wait
    /// between them it does not tell apart, and of those the one whose
    /// question came to wait first is the next. That may be a question
    /// that was sent a read after the other's had come to be the first.
    ///
    /// A read sent for having been passed is counted as any is
    /// ([`Paced::counts`]): to its question, and the line's own comes to
    /// what the question had had before it. It may be the read of the
    /// question that has had least. Where its question has had more
    /// than others that wait, a question that comes for the first time
    /// after it is counted as having had that much, and waits for each
    /// of those to have had it, with none of that counted as given past
    /// its own read ([`Paced::had`] says how much that is). Were the
    /// line's own left where it was, a question whose reads are sent so
    /// one after another would get ahead of it by all of them, and the
    /// next question to come would be sent as much before that one's
    /// next read.
    ///
    /// So a read that has come to be its question's first is sent when
    /// no more than this has been given before it: to each question that
    /// waited then, what brings it to what the read's question has had,
    /// and a read more; to those that came to wait later, what the pace
    /// sends in [`PASSED`], and the read that came to that; and a read
    /// of each question whose first has been passed for as long or
    /// longer. A question is ahead of one that waits by no more than its
    /// own last read, where that was the first of the question that had
    /// had least, and the questions that wait at once are no more than
    /// are under way.
    ///
    /// A read whose asker has stopped waiting is passed, and so is one of
    /// a reading that was let go of, whether or not what waits for it has
    /// been ended. Neither is counted to its question. A question whose
    /// reads that waited were all passed so has left the line, and what
    /// it had is kept as of any that leaves ([`Paced::leaves`]).
    fn turn(&mut self, reads: &Reads) -> Option<(u64, tokio::sync::oneshot::Sender<tokio::time::Instant>)> {
        let mut nth = 0;
        while nth < self.waiting.len() {
            let waits = &mut self.waiting[nth].reads;
            while waits.front().is_some_and(Waits::gone) {
                waits.pop_front();
            }
            if waits.is_empty() {
                let asks = self.waiting.remove(nth);
                self.leaves(asks.whose, asks.had);
            } else {
                nth += 1;
            }
        }
        let passed = self.waiting.iter().enumerate().filter(|(_, asks)| asks.passed >= self.may_pass).min_by_key(|(_, asks)| asks.first_since).map(|(nth, _)| nth);
        let nth = match passed {
            Some(nth) => {
                reads.pace_passed.fetch_add(1, Relaxed);
                nth
            }
            None => self.waiting.iter().enumerate().min_by_key(|(_, asks)| (asks.had, asks.reads.front().map_or(0, |read| read.bytes))).map(|(nth, _)| nth)?,
        };
        let asks = &mut self.waiting[nth];
        let read = asks.reads.pop_front()?;
        let (whose, came, had) = (asks.whose, asks.came, asks.had);
        for other in self.waiting.iter_mut().filter(|other| other.whose != whose && other.first_since < came) {
            other.passed = other.passed.saturating_add(read.bytes);
        }
        let had = self.counts(had, read.bytes);
        let first_since = self.came;
        let asks = &mut self.waiting[nth];
        asks.had = had;
        asks.first_since = first_since;
        asks.passed = 0;
        if asks.reads.is_empty() {
            self.waiting.remove(nth);
            self.leaves(whose, had);
        }
        Some((read.bytes, read.tell))
    }

    /// Give the reads that wait their times, each in its question's turn
    /// ([`Paced::turn`]), no further ahead of `now` than [`AHEAD`], by the
    /// task that does so ([`Giving`]). When the next is to be given its
    /// time, and `None` when none is left waiting.
    fn gives(&mut self, now: tokio::time::Instant, pace: &Pace) -> Option<tokio::time::Instant> {
        // Come later than the burst makes up for: the pace stood still
        // that long with these waiting.
        if let Some(late) = now.checked_sub(pace.burst).and_then(|from| from.checked_duration_since(self.at)) {
            pace.reads.pace_late_ns.fetch_add(late.as_nanos() as u64, Relaxed);
        }
        loop {
            if self.at > now + AHEAD {
                return Some(self.at - AHEAD);
            }
            let (bytes, tell) = self.turn(&pace.reads)?;
            let at = self.next(bytes, now, pace);
            let _ = tell.send(at);
        }
    }
}

impl Pace {
    fn new(bytes_a_second: u64, burst: u64, reads: Arc<Reads>) -> Arc<Pace> {
        let pace = Arc::new(Pace {
            bytes_a_second: bytes_a_second as f64,
            burst: Duration::from_secs_f64(burst as f64 / bytes_a_second as f64),
            line: Mutex::new(Paced {
                at: tokio::time::Instant::now(),
                waiting: Vec::new(),
                turning: false,
                own: 0,
                left: Vec::new(),
                came: 0,
                may_pass: ((bytes_a_second as f64 * PASSED.as_secs_f64()) as u64).max(1),
            }),
            home_gone: Default::default(),
            reads,
        });
        #[cfg(test)]
        pace.reads.paces.lock().expect("paces").push(Arc::downgrade(&pace));
        pace
    }

    /// Start the task that gives the reads that wait their times: at home
    /// while there is one, and else where this is asked.
    fn give(self: &Arc<Self>) {
        let home = self.reads.home.get().filter(|_| !self.home_gone.load(Relaxed));
        let giving = Giving { pace: self.clone(), at_home: home.is_some(), done: false };
        match home.cloned().or_else(|| tokio::runtime::Handle::try_current().ok()) {
            // A runtime that has ended lets go of the task at once, and
            // the reads have their times from that ([`Giving`]).
            Some(runtime) => drop(runtime.spawn(giving.turns())),
            None => drop(giving),
        }
    }

    /// [`Pace::turn_of`], for a read of no reading, which none lets go of.
    #[cfg(test)]
    async fn turn(self: &Arc<Self>, bytes: u64, whose: usize) -> Duration {
        self.turn_of(bytes, whose, None).await.expect("a time for a read of no reading")
    }

    /// Wait until a read of `bytes` for the question `whose` may be sent.
    /// How long that was: nothing for a read sent as it came, and for one
    /// that waited in the line all of its wait, for the task to give it
    /// its time and for that time to come. A time given late may be no
    /// later than the read came, by as much as the burst makes up for:
    /// the read waited for it all the same, and that is counted. `None`
    /// where the read is of `reading` and that was let go of
    /// ([`Scanning`]): it is not to be sent.
    async fn turn_of(self: &Arc<Self>, bytes: u64, whose: usize, reading: Option<&Arc<crate::parquet_io::Reading>>) -> Option<Duration> {
        if reading.is_some_and(|reading| reading.is_gone()) {
            return None;
        }
        let now = tokio::time::Instant::now();
        let (told, give) = {
            let mut line = self.line.lock().expect("pace");
            if line.waiting.is_empty() && line.at <= now + AHEAD {
                line.sent(whose, bytes);
                (Ok(line.next(bytes, now, self)), false)
            } else {
                let (tell, told) = tokio::sync::oneshot::channel();
                let questions = line.waits(whose, Waits { bytes, reading: reading.cloned(), tell });
                self.reads.pace_questions_most.fetch_max(questions as u64, Relaxed);
                (Err(told), !std::mem::replace(&mut line.turning, true))
            }
        };
        // With the line let go: a task that is let go of unrun takes it.
        if give {
            self.give();
        }
        let at = match told {
            // Sent as it came.
            Ok(at) if at <= now => return Some(Duration::ZERO),
            Ok(at) => at,
            // The task that gives the times lets go of no read that waits,
            // but one of a reading let go of, which it passes.
            Err(told) => told.await.ok()?,
        };
        tokio::time::sleep_until(at).await;
        Some(now.elapsed())
    }
}

/// The task that gives a pace's waiting reads their times
/// ([`Giving::turns`]), and what is left of it when it is let go of before
/// its end, as a runtime that ends lets go of its tasks and one that has
/// ended lets go of what it is given: every read that waits is then given
/// its time at once, each in its question's turn, at the pace. No read that
/// comes later goes between them, and none of them waits for a task that
/// is gone.
struct Giving {
    pace: Arc<Pace>,
    /// On the runtime the reader said ([`Reads::home`]).
    at_home: bool,
    /// It ended with none waiting.
    done: bool,
}

impl Giving {
    /// Give the reads that wait their times, each in its question's turn,
    /// no further ahead than [`AHEAD`]; ends when none waits.
    async fn turns(mut self) {
        loop {
            let until = {
                let mut line = self.pace.line.lock().expect("pace");
                match line.gives(tokio::time::Instant::now(), &self.pace) {
                    Some(until) => until,
                    None => {
                        line.turning = false;
                        self.done = true;
                        return;
                    }
                }
            };
            tokio::time::sleep_until(until).await;
        }
    }
}

impl Drop for Giving {
    fn drop(&mut self) {
        if self.done {
            return;
        }
        if self.at_home {
            self.pace.home_gone.store(true, Relaxed);
        }
        let mut line = self.pace.line.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let now = tokio::time::Instant::now();
        while let Some((bytes, tell)) = line.turn(&self.pace.reads) {
            let at = line.next(bytes, now, &self.pace);
            let _ = tell.send(at);
        }
        line.turning = false;
    }
}

impl Counted {
    pub fn new(inner: Arc<dyn ObjectStore>, reads: Arc<Reads>) -> Self {
        Counted { inner, reads, second_after: None, allowance: AtomicI64::new(ALLOWANCE_MAX), earns: READ_EARNS, most: ALLOWANCE_MAX, sooner: None, pace: None, gate: None, gate_of_parts: None }
    }

    /// Send ranged reads no faster than `bytes_a_second`, after a first
    /// `burst` bytes. `None`: as they are asked for.
    pub fn with_pace(self, bytes_a_second: Option<u64>, burst: u64) -> Self {
        Counted { pace: bytes_a_second.filter(|rate| *rate > 0).map(|rate| Pace::new(rate, burst, self.reads.clone())), ..self }
    }

    /// Keep no more than `reads` ranged reads out at once. 0: no bound.
    pub fn with_at_once(self, reads: usize) -> Self {
        let gate = || (reads > 0).then(|| Arc::new(tokio::sync::Semaphore::new(reads)));
        Counted { gate: gate(), gate_of_parts: gate(), ..self }
    }

    /// Send a ranged read again when it has not finished after `after`.
    pub fn with_second_after(self, after: Option<Duration>) -> Self {
        Counted { second_after: after, ..self }
    }

    /// Send a read again once it has taken longer than `percent` in a
    /// hundred of the recent reads did, and no later than after the wait
    /// [`Counted::with_second_after`] sets. 0: after that wait always.
    pub fn with_second_sooner(self, percent: u64) -> Self {
        Counted { sooner: (percent > 0).then(|| Sooner::new(percent)), most: if percent > 0 { ALLOWANCE_MAX_SOONER } else { ALLOWANCE_MAX }, ..self }
    }

    /// Let one read in `reads` be sent twice, where one in ten may be.
    pub fn with_second_share(self, reads: u64) -> Self {
        Counted { earns: (SECOND_COSTS / reads.clamp(1, SECOND_COSTS as u64) as i64).max(1), ..self }
    }

    /// One read's headers, timed.
    async fn headers(inner: &dyn ObjectStore, reads: &Reads, location: &Path, options: GetOptions) -> Result<GetResult> {
        let started = Instant::now();
        let result = inner.get_opts(location, options).await?;
        Reads::count(&reads.wait_ns, &reads.slow, started.elapsed());
        Ok(result)
    }

    /// One read with its body: a part's on the threads the reader's own
    /// questions are answered on, since what it leaves behind it is used by
    /// those as well ([`crate::home`]), and any other where it is asked for.
    async fn whole(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        if !crate::home::is_away() {
            return Counted::with_its_body(&*self.inner, &self.reads, location, options).await;
        }
        let (inner, reads, location) = (self.inner.clone(), self.reads.clone(), location.clone());
        let read = async move { Counted::with_its_body(&*inner, &reads, &location, options).await };
        crate::home::at_home_while_wanted(read).await.map_err(|gone| object_store::Error::Generic { store: "siglake", source: gone.into() })?
    }

    /// One ranged read with its body, which every caller of one waits for:
    /// the time to its headers and the time through its body are counted
    /// apart, and so is the longest the body stood still.
    async fn with_its_body(inner: &dyn ObjectStore, reads: &Reads, location: &Path, options: GetOptions) -> Result<GetResult> {
        let mut result = Counted::headers(inner, reads, location, options).await?;
        let mut stream = match std::mem::replace(&mut result.payload, GetResultPayload::Stream(futures::stream::empty().boxed())) {
            GetResultPayload::Stream(stream) => stream,
            file => {
                result.payload = file;
                return Ok(result);
            }
        };
        let started = Instant::now();
        let (mut last, mut gap) = (started, Duration::ZERO);
        let mut parts: Vec<Bytes> = Vec::new();
        while let Some(part) = stream.next().await {
            let now = Instant::now();
            gap = gap.max(now - last);
            last = now;
            parts.push(part?);
        }
        Reads::count(&reads.body_ns, &reads.slow_body, started.elapsed());
        reads.longest_gap_ns.fetch_max(gap.as_nanos() as u64, Relaxed);
        // The body in memory of its own size, also where it came in one
        // part: a part is cut from the buffer the connection reads into,
        // which may be many times as long and stays in memory for as long
        // as the part is held, and what is read here may be kept.
        let body = {
            let mut body = BytesMut::with_capacity(parts.iter().map(Bytes::len).sum());
            parts.iter().for_each(|part| body.extend_from_slice(part));
            body.freeze()
        };
        result.payload = GetResultPayload::Stream(futures::stream::once(async move { Ok(body) }).boxed());
        Ok(result)
    }

    /// One ranged read, sent a second time if the first is slow to finish
    /// and the allowance has room. The slower of the two is dropped, which
    /// closes it.
    async fn get_twice(&self, location: &Path, options: GetOptions, after: Duration) -> Result<GetResult> {
        let _ = self.allowance.try_update(Relaxed, Relaxed, |left| Some((left + self.earns).min(self.most)));
        let bytes = match &options.range {
            Some(GetRange::Bounded(range)) => range.end.saturating_sub(range.start),
            Some(GetRange::Suffix(bytes)) => *bytes,
            _ => 0,
        };
        let allowed = Duration::from_millis(bytes / BYTES_A_MS);
        let after = self.sooner.as_ref().map_or(after, |sooner| sooner.after(after)) + allowed;
        let _out = self.sooner.as_ref().map(Sooner::sent);
        let sent = Instant::now();
        // The read has ended: what it took, for telling later ones slow, and for the list of reads.
        let ended = |second: Option<Duration>, second_won: bool| {
            if let Some(sooner) = &self.sooner {
                sooner.note(sent.elapsed().saturating_sub(allowed));
            }
            if let Some(since) = listing() {
                let listed = Listed { bytes, sent_us: sent.saturating_duration_since(since).as_micros() as u64, took_us: sent.elapsed().as_micros() as u64, second_us: second.map(|at| at.as_micros() as u64), second_won };
                self.reads.listed.lock().expect("listed reads").push(listed);
            }
        };
        let first = self.whole(location, options.clone());
        tokio::pin!(first);
        if let Ok(result) = tokio::time::timeout(after, &mut first).await {
            ended(None, false);
            return result;
        }
        if self.allowance.try_update(Relaxed, Relaxed, |left| (left >= SECOND_COSTS).then(|| left - SECOND_COSTS)).is_err() {
            let result = first.await;
            ended(None, false);
            return result;
        }
        self.reads.gets.fetch_add(1, Relaxed);
        self.reads.second.fetch_add(1, Relaxed);
        let second_at = sent.elapsed();
        let second = self.whole(location, options);
        tokio::pin!(second);
        // If one fails the other may still answer.
        let (result, second_won) = tokio::select! {
            result = &mut first => match result {
                Ok(result) => (Ok(result), false),
                Err(_) => (second.await, true),
            },
            result = &mut second => match result {
                Ok(result) => {
                    self.reads.second_won.fetch_add(1, Relaxed);
                    (Ok(result), true)
                }
                Err(_) => (first.await, false),
            },
        };
        ended(Some(second_at), second_won);
        result
    }
}

impl fmt::Display for Counted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "counted({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for Counted {
    async fn put_opts(&self, location: &Path, payload: PutPayload, opts: PutOptions) -> Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(&self, location: &Path, opts: PutMultipartOptions) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    // Ranges are read through the default `get_ranges`, which merges
    // neighbours and then comes here once per request it makes.
    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        let ranged = options.range.is_some() && !options.head;
        // Whose read it is, where a question's scan or its plan's making says so ([`Asking`]),
        // and of which reading, where it is a scan's ([`Scanning`]).
        let question = options.extensions.get::<Arc<crate::lanes::Question>>().cloned();
        let reading = options.extensions.get::<Arc<crate::parquet_io::Reading>>().cloned();
        let mut paced = Duration::ZERO;
        if let (Some(pace), true) = (&self.pace, ranged) {
            let bytes = match &options.range {
                Some(GetRange::Bounded(range)) => range.end.saturating_sub(range.start),
                Some(GetRange::Suffix(bytes)) => *bytes,
                _ => 0,
            };
            // A question's reads wait their turn among the questions' ([`Pace`]),
            // told apart by their numbers, since a pace keeps what a question had
            // after it has left the line; those that name none are one asker together.
            let whose = question.as_ref().map_or(0, |question| question.number());
            paced = match pace.turn_of(bytes, whose, reading.as_ref()).await {
                Some(paced) => paced,
                // Of a reading that was let go of: no one waits for these
                // bytes, and what asks here is about to be ended.
                None => return Err(object_store::Error::Generic { store: "siglake", source: "the question this was to be read for is gone".into() }),
            };
            self.reads.pace_ns.fetch_add(paced.as_nanos() as u64, Relaxed);
        }
        // Counted once it has had its turn at the pace: a read that is
        // turned away there, or let go of while it waits there, is not
        // sent, and is no request.
        self.reads.gets.fetch_add(1, Relaxed);
        let _turn = match if crate::home::is_away() { &self.gate_of_parts } else { &self.gate } {
            Some(gate) if ranged => gate.acquire().await.ok(),
            _ => None,
        };
        let result = match self.second_after {
            Some(after) if ranged => self.get_twice(location, options, after).await?,
            _ if ranged || crate::home::is_away() => self.whole(location, options).await?,
            _ => Counted::headers(&*self.inner, &self.reads, location, options).await?,
        };
        self.reads.bytes.fetch_add(result.range.end - result.range.start, Relaxed);
        if let Some(question) = &question {
            question.read(result.range.end - result.range.start, paced);
        }
        Ok(result)
    }

    fn delete_stream(&self, locations: BoxStream<'static, Result<Path>>) -> BoxStream<'static, Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.reads.gets.fetch_add(1, Relaxed);
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.reads.gets.fetch_add(1, Relaxed);
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn ranges_are_read_through_small_gaps_and_cut_out_again() {
        let object: Vec<u8> = (0..=255u8).cycle().take(4000).collect();
        let ranges = [1000..1100u64, 10..20, 25..40, 1090..1200, 3000..3001, 40..41, 500..500];
        let far = u64::MAX;
        assert_eq!(merged_ranges(&ranges, 8, far), vec![10..41, 500..500, 1000..1200, 3000..3001]);
        assert_eq!(merged_ranges(&ranges, 0, far), vec![10..20, 25..41, 500..500, 1000..1200, 3000..3001]);
        assert_eq!(merged_ranges(&[], 8, far), Vec::<Range<u64>>::new());
        // No read much longer than asked: a neighbour starts its own, but
        // not one that overlaps the read before it.
        assert_eq!(merged_ranges(&ranges, 8, 20), vec![10..20, 25..41, 500..500, 1000..1200, 3000..3001]);
        assert_eq!(merged_ranges(&[0..600, 600..900, 900..1100, 1100..1101], 64, 1000), vec![0..900, 900..1101]);
        for gap in [0, 8, 600, 10_000] {
            let asked = std::sync::Mutex::new(Vec::new());
            let read = read_ranges(
                &ranges,
                |range| {
                    asked.lock().unwrap().push(range.clone());
                    let bytes = Bytes::copy_from_slice(&object[range.start as usize..range.end as usize]);
                    async move { Ok(bytes) }
                },
                gap,
            )
            .await
            .unwrap();
            assert_eq!(asked.into_inner().unwrap(), merged_ranges(&ranges, gap, READ_BYTES));
            for (range, bytes) in ranges.iter().zip(read) {
                assert_eq!(&bytes[..], &object[range.start as usize..range.end as usize], "{range:?} with a gap of {gap}");
            }
        }
    }
    use object_store::memory::InMemory;

    #[tokio::test]
    async fn a_range_kept_is_of_its_store_as_well_as_of_its_path() {
        use object_store::local::LocalFileSystem;
        let reads = Arc::new(Reads::default());
        let dir = std::env::temp_dir().join(format!("siglake-slices-stores-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let key = Path::from("t/data/a.parquet");
        let mut stores = Vec::new();
        for (name, byte) in [("acme", b'a'), ("other", b'o')] {
            std::fs::create_dir_all(dir.join(name)).unwrap();
            let store = Counted::new(Arc::new(LocalFileSystem::new_with_prefix(dir.join(name)).unwrap()), reads.clone());
            store.put(&key, vec![byte; 4096].into()).await.unwrap();
            stores.push((store, byte));
        }
        let slices = Slices::new(1 << 20, reads.clone());
        // The one path and the one range in two stores are two objects: each is answered its own, read and then kept.
        for turn in 0..2 {
            for (store, byte) in &stores {
                let got = slices.read(store, &key, &[0..1024], 0, |_| true).await.unwrap();
                assert!(got[0].len() == 1024 && got[0].iter().all(|read| read == byte), "turn {turn}: {store} was answered another store's bytes");
            }
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn ranges_read_once_are_answered_from_memory_until_newer_ones_push_them_out() {
        let reads = Arc::new(Reads::default());
        let store = Counted::new(Arc::new(InMemory::new()), reads.clone());
        let key = Path::from("t/index/a.puffin");
        let body: Vec<u8> = (0..1_000_000u32).map(|i| (i % 251) as u8).collect();
        store.put(&key, body.clone().into()).await.unwrap();
        let slices = Slices::new(300_000, reads.clone());
        let gets = || reads.gets.load(Relaxed);
        let same = |ranges: &[Range<u64>], got: &[Bytes]| ranges.iter().zip(got).all(|(range, bytes)| bytes[..] == body[range.start as usize..range.end as usize]);

        // Three ranges, given out of file order: the two near each other
        // come in one request, the third in another.
        let ranges = [500_000..600_000, 0..1000, 5000..6000];
        let before = gets();
        let got = slices.read(&store, &key, &ranges, 64 << 10, |_| true).await.unwrap();
        assert!(same(&ranges, &got));
        assert_eq!((gets() - before, slices.held()), (2, (3, 102_000 + 3 * SLICE_OVERHEAD)));
        // Asked again, and one of them alone: nothing is asked of the store.
        let got = slices.read(&store, &key, &ranges, 64 << 10, |_| true).await.unwrap();
        assert!(same(&ranges, &got));
        let got = slices.read(&store, &key, &ranges[2..], 0, |_| true).await.unwrap();
        assert!(same(&ranges[2..], &got));
        assert_eq!((gets() - before, reads.kept_reads.load(Relaxed), reads.kept_bytes.load(Relaxed)), (2, 4, 103_000));
        // The same range of another file is another range.
        let other = Path::from("t/index/b.puffin");
        store.put(&other, vec![7u8; 2000].into()).await.unwrap();
        let got = slices.read(&store, &other, &[0..1000], 0, |_| false).await.unwrap();
        assert_eq!((got[0].len(), got[0][0], gets() - before, slices.held().0), (1000, 7, 3, 3));

        // A range that does not fit beside the others pushes out the one
        // unused longest: the hundred thousand bytes, asked for before the
        // two short ranges the second time round.
        let large = [100_000..300_000];
        let got = slices.read(&store, &key, &large, 0, |_| true).await.unwrap();
        assert!(same(&large, &got));
        assert_eq!(slices.held(), (3, 202_000 + 3 * SLICE_OVERHEAD));
        let before = gets();
        slices.read(&store, &key, &[0..1000, 5000..6000, 100_000..300_000], 0, |_| true).await.unwrap();
        assert_eq!(gets() - before, 0);
        let got = slices.read(&store, &key, &[500_000..600_000], 0, |_| false).await.unwrap();
        assert!(same(&[500_000..600_000], &got));
        assert_eq!(gets() - before, 1);
        // And one longer than everything that may be kept is read and not kept.
        let held = slices.held();
        slices.read(&store, &key, &[0..400_000], 0, |_| true).await.unwrap();
        assert_eq!(slices.held(), held);
    }

    #[tokio::test]
    async fn a_range_kept_is_memory_of_its_own() {
        let reads = Arc::new(Reads::default());
        let store = Counted::new(Arc::new(InMemory::new()), reads.clone());
        let key = Path::from("t/data/a.parquet");
        let body: Vec<u8> = (0..1_000_000u32).map(|i| (i % 251) as u8).collect();
        store.put(&key, body.clone().into()).await.unwrap();
        let slices = Slices::new(600_000, reads.clone());
        let object = Slices::object(&store, &key);
        let object: &str = &object;
        let within = |part: &Bytes, of: &Bytes| of.as_ptr_range().contains(&part.as_ptr());

        // Two ranges read in one request are handed over as parts of the
        // one read, and kept as copies: neither kept range holds the read.
        let near = [0..1000, 5000..6000];
        let got = slices.read(&store, &key, &near, 64 << 10, |_| true).await.unwrap();
        assert_eq!((got[1].as_ptr() as usize).wrapping_sub(got[0].as_ptr() as usize), 5000, "the two are parts of one read");
        let kept: Vec<Bytes> = near.iter().map(|range| slices.kept(object, range).expect("kept")).collect();
        assert!(kept.iter().zip(&near).all(|(kept, range)| kept[..] == body[range.start as usize..range.end as usize]));
        assert_ne!((kept[1].as_ptr() as usize).wrapping_sub(kept[0].as_ptr() as usize), 5000, "the kept ranges are parts of one read");
        assert!(!within(&kept[0], &got[0]) && !within(&kept[1], &got[1]));
        // A range that was a read by itself is kept as it came: nothing
        // else is held with it.
        let alone = [500_000..600_000];
        let got = slices.read(&store, &key, &alone, 64 << 10, |_| true).await.unwrap();
        let kept = slices.kept(object, &alone[0]).expect("kept");
        assert_eq!((kept.as_ptr(), kept.len()), (got[0].as_ptr(), 100_000));
        // And what the store hands over for one read is not a part of
        // something longer: here, of the object as the store has it.
        let stored = store.inner.get(&key).await.unwrap().bytes().await.unwrap();
        let read = store.get_range(&key, 200..300).await.unwrap();
        assert!(within(&store.inner.get_range(&key, 200..300).await.unwrap(), &stored), "this store hands over parts of what it holds");
        assert!(!within(&read, &stored));
        // A reader that reads the store its own way says which it is.
        let piece = Bytes::from(body[700_000..800_000].to_vec());
        slices.hold(object, &(700_000..700_100), &piece.slice(0..100), false);
        slices.hold(object, &(700_000..800_000), &piece, true);
        assert!(!within(&slices.kept(object, &(700_000..700_100)).expect("kept"), &piece));
        assert_eq!(slices.kept(object, &(700_000..800_000)).expect("kept").as_ptr(), piece.as_ptr());
        assert_eq!(slices.held(), (5, 202_100 + 5 * SLICE_OVERHEAD));
    }

    /// A store whose first read takes `slow`, or fails if `fails`.
    #[derive(Debug)]
    struct SlowFirst {
        inner: InMemory,
        reads: AtomicU64,
        slow: Duration,
        fails: bool,
    }

    impl fmt::Display for SlowFirst {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "slow first({})", self.inner)
        }
    }

    #[async_trait]
    impl ObjectStore for SlowFirst {
        async fn put_opts(&self, location: &Path, payload: PutPayload, opts: PutOptions) -> Result<PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(&self, location: &Path, opts: PutMultipartOptions) -> Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
            if self.reads.fetch_add(1, Relaxed) == 0 {
                tokio::time::sleep(self.slow).await;
                if self.fails {
                    return Err(object_store::Error::NotImplemented { operation: "the first read".into(), implementer: "this test".into() });
                }
            }
            self.inner.get_opts(location, options).await
        }

        fn delete_stream(&self, locations: BoxStream<'static, Result<Path>>) -> BoxStream<'static, Result<Path>> {
            self.inner.delete_stream(locations)
        }

        fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    async fn counted(slow: Duration, fails: bool, second_after: Option<Duration>) -> (Counted, Arc<Reads>, Path) {
        let (inner, key) = (InMemory::new(), Path::from("a"));
        inner.put(&key, PutPayload::from_static(b"0123456789")).await.unwrap();
        let reads = Arc::new(Reads::default());
        let slow = SlowFirst { inner, reads: AtomicU64::new(0), slow, fails };
        (Counted::new(Arc::new(slow), reads.clone()).with_second_after(second_after), reads, key)
    }

    /// Says on which thread it is asked and its bodies are read, and never
    /// ends the read of `b`.
    #[derive(Debug, Default)]
    struct SaysWhere {
        inner: InMemory,
        on: Arc<std::sync::Mutex<Vec<String>>>,
        under_way: Arc<AtomicU64>,
    }

    impl fmt::Display for SaysWhere {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("says where")
        }
    }

    #[async_trait]
    impl ObjectStore for SaysWhere {
        async fn put_opts(&self, location: &Path, payload: PutPayload, opts: PutOptions) -> Result<PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(&self, location: &Path, opts: PutMultipartOptions) -> Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
            struct UnderWay(Arc<AtomicU64>);
            impl Drop for UnderWay {
                fn drop(&mut self) {
                    self.0.fetch_sub(1, Relaxed);
                }
            }
            self.under_way.fetch_add(1, Relaxed);
            let _under_way = UnderWay(self.under_way.clone());
            let on = || std::thread::current().name().unwrap_or_default().to_string();
            self.on.lock().unwrap().push(on());
            if location.as_ref() == "b" {
                std::future::pending::<()>().await;
            }
            let mut result = self.inner.get_opts(location, options).await?;
            let GetResultPayload::Stream(body) = std::mem::replace(&mut result.payload, GetResultPayload::Stream(futures::stream::empty().boxed())) else { panic!("a body in memory") };
            let said = self.on.clone();
            result.payload = GetResultPayload::Stream(body.inspect(move |_| said.lock().unwrap().push(on())).boxed());
            Ok(result)
        }

        fn delete_stream(&self, locations: BoxStream<'static, Result<Path>>) -> BoxStream<'static, Result<Path>> {
            self.inner.delete_stream(locations)
        }

        fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    /// A read that a part asks of the store is sent and taken on the threads
    /// the reader's own questions are answered on, whichever kind of read it
    /// is, and any other where it is asked for: a connection that a part had
    /// opened would stand still with the parts' threads, for whoever is given
    /// it next. And it is ended when the part lets go of it.
    #[test]
    fn a_part_reads_of_the_store_on_the_readers_own_threads() {
        let home = tokio::runtime::Builder::new_multi_thread().worker_threads(1).thread_name("home").enable_all().build().unwrap();
        let parts = crate::home::for_parts(1, home.handle().clone()).unwrap();
        let (on, under_way) = (Arc::new(std::sync::Mutex::new(Vec::new())), Arc::new(AtomicU64::new(0)));
        let inner = SaysWhere { inner: InMemory::new(), on: on.clone(), under_way: under_way.clone() };
        home.block_on(inner.put(&Path::from("a"), PutPayload::from_static(b"0123456789"))).unwrap();
        for second_after in [None, Some(Duration::from_secs(60))] {
            let store = Arc::new(Counted::new(Arc::new(SaysWhere { inner: inner.inner.fork(), on: on.clone(), under_way: under_way.clone() }), Arc::new(Reads::default())).with_second_after(second_after));
            for (threads, name) in [(&parts, "home"), (&home, "home")] {
                let reads = store.clone();
                let read = threads.block_on(threads.spawn(async move {
                    let key = Path::from("a");
                    (reads.get_range(&key, 2..5).await.unwrap(), reads.get(&key).await.unwrap().bytes().await.unwrap())
                }));
                assert_eq!(read.unwrap(), (Bytes::from_static(b"234"), Bytes::from_static(b"0123456789")));
                let on = std::mem::take(&mut *on.lock().unwrap());
                assert!(on.len() >= 4 && on.iter().all(|on| on == name), "{on:?}");
            }
            // One that nobody waits for any more is no longer under way.
            let reads = store.clone();
            let waits = parts.spawn(async move { reads.get_range(&Path::from("b"), 0..1).await });
            let until = |many: u64| {
                let began = Instant::now();
                while under_way.load(Relaxed) != many && began.elapsed() < Duration::from_secs(20) {
                    std::thread::sleep(Duration::from_millis(1));
                }
                assert_eq!(under_way.load(Relaxed), many);
            };
            until(1);
            waits.abort();
            until(0);
            on.lock().unwrap().clear();
        }
        crate::joined::end(home, crate::joined::WITHIN);
        crate::joined::end(parts, crate::joined::WITHIN);
    }

    /// A megabyte a second: a question asks for half a second of reads at
    /// once, and another's read of a few bytes comes after them. On a
    /// clock that is stepped, as are the other tests of a pace on one
    /// runtime: the times are the ones the pace gives, to the millisecond
    /// the runtime's timers go by, whatever the machine is doing.
    #[tokio::test(start_paused = true)]
    async fn reads_that_wait_at_the_pace_take_turns_by_question() {
        let ms = Duration::from_millis;
        let reads = Arc::new(Reads::default());
        let pace = Pace::new(1 << 20, 0, reads.clone());
        let began = tokio::time::Instant::now();
        let asked = |bytes: u64, whose: usize| {
            let pace = pace.clone();
            tokio::spawn(async move {
                pace.turn(bytes, whose).await;
                began.elapsed()
            })
        };
        let many: Vec<_> = (0..10).map(|_| asked(50 << 10, 1)).collect();
        tokio::time::sleep(ms(20)).await;
        let (other, said_nothing) = (asked(1 << 10, 2), asked(1 << 10, 0));
        let (other, said_nothing) = (other.await.unwrap(), said_nothing.await.unwrap());
        // Each behind the read of the first question that had been sent
        // when it came, 49 ms of the pace, and behind no other of the
        // ten: the first question has had that read, and these two
        // nothing. The one is sent at 49 ms, and the other behind its
        // kilobyte.
        assert!(other >= ms(46) && other <= ms(50) && said_nothing >= other && said_nothing <= ms(51), "{other:?} {said_nothing:?}");
        // Three askers' reads waited at once, the one that says nothing among them.
        assert_eq!(reads.pace_questions_most.load(Relaxed), 3);
        // The ten are sent in the 441 ms that nine of them and the two
        // kilobytes take at the pace, no sooner and no later.
        let mut last = Duration::ZERO;
        for sent in many {
            last = last.max(sent.await.unwrap());
        }
        assert!(last >= ms(440) && last <= ms(445), "{last:?}");
        // With nothing waiting, a read goes at once and no task is left giving turns.
        tokio::time::sleep(ms(60)).await;
        assert_eq!(pace.turn(1 << 10, 3).await, Duration::ZERO);
        assert!(!pace.line.lock().unwrap().turning);
    }

    /// A read of `bytes` for `whose` asked of `pace` on a task of its own:
    /// when it was sent, from `began`.
    fn sent_at(pace: &Arc<Pace>, began: tokio::time::Instant, bytes: u64, whose: usize) -> tokio::task::JoinHandle<Duration> {
        let pace = pace.clone();
        tokio::spawn(async move {
            pace.turn(bytes, whose).await;
            began.elapsed()
        })
    }

    /// A megabyte a second. Two questions each ask for half a second of
    /// reads at once, a tenth of a second each, as two searches of long
    /// text do, and a third comes with ten reads of a kilobyte.
    #[tokio::test(start_paused = true)]
    async fn a_question_of_small_reads_waits_for_what_was_sent_and_not_for_a_large_read_of_each_other_before_each_of_its_own() {
        let ms = Duration::from_millis;
        let pace = Pace::new(1 << 20, 0, Arc::default());
        let began = tokio::time::Instant::now();
        let large: Vec<_> = (0..10).map(|nth| sent_at(&pace, began, 100 << 10, 1 + nth / 5)).collect();
        tokio::time::sleep(ms(20)).await;
        let small: Vec<_> = (0..10).map(|_| sent_at(&pace, began, 1 << 10, 3)).collect();
        let mut sent = Vec::new();
        for read in small {
            sent.push(read.await.unwrap());
        }
        // Its first is sent behind the read that had been sent when it
        // came, 98 ms of the pace. The one question has had that read, and
        // the other nothing, as the third has: the other's first goes
        // behind the third's first, 98 ms more, and then the rest of the
        // ten before either's next. By a read of each in turn the tenth
        // was sent behind nine rounds of the two, at 1.8 s.
        assert!(sent[0] >= ms(95) && sent[0] <= ms(100) && sent[9] >= ms(200) && sent[9] <= ms(210), "{sent:?}");
        // The bytes sent in a second are the same: the last of the large
        // reads goes when nine of them and the ten kilobytes have had
        // their time.
        let mut last = Duration::ZERO;
        for read in large {
            last = last.max(read.await.unwrap());
        }
        assert!(last >= ms(885) && last <= ms(893), "{last:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn of_questions_that_have_had_the_same_the_one_with_the_smaller_read_is_sent_first() {
        let ms = Duration::from_millis;
        let pace = Pace::new(1 << 20, 0, Arc::default());
        let began = tokio::time::Instant::now();
        // A tenth of a second of the pace is taken by a third question's
        // read. Behind it come a read of a tenth of a second and then one
        // of a kilobyte, of two questions that have had nothing.
        assert_eq!(pace.turn(100 << 10, 9).await, Duration::ZERO);
        let (large, small) = (sent_at(&pace, began, 100 << 10, 1), sent_at(&pace, began, 1 << 10, 2));
        let (large, small) = (large.await.unwrap(), small.await.unwrap());
        // The kilobyte at 98 ms and the other behind it, where the one
        // that came first would keep the other waiting 98 ms more.
        assert!(small >= ms(95) && small <= ms(99) && large >= small && large <= ms(101), "{small:?} {large:?}");
    }

    /// A megabyte a second, and two questions that each ask for eight
    /// tenths of a second of reads at once. A third comes with three such
    /// reads when the two have been sent three each.
    #[tokio::test(start_paused = true)]
    async fn a_question_that_comes_to_wait_has_had_what_the_line_has_and_not_nothing() {
        let ms = Duration::from_millis;
        let pace = Pace::new(1 << 20, 0, Arc::default());
        let began = tokio::time::Instant::now();
        let _two: Vec<_> = (0..16).map(|nth| sent_at(&pace, began, 100 << 10, 1 + nth / 8)).collect();
        tokio::time::sleep(ms(500)).await;
        let third: Vec<_> = (0..3).map(|_| sent_at(&pace, began, 100 << 10, 3)).collect();
        let mut sent = Vec::new();
        for read in third {
            sent.push(read.await.unwrap());
        }
        // The two have had 300 KiB each, and the third comes with what
        // the one last sent a read had had before that read, 200 KiB: one
        // read of it is sent next, at 586 ms, and then the three have had
        // the same and are sent a read each in the order they came, its
        // second at 879 ms and its third at 1,172. Counted as one that
        // has had nothing, it would be sent all three before either's
        // next.
        assert!(sent[0] >= ms(583) && sent[0] <= ms(589) && sent[1] >= ms(876) && sent[1] <= ms(882) && sent[2] >= ms(1169) && sent[2] <= ms(1175), "{sent:?}");
    }

    /// A megabyte a second. One question is sent a tenth of a second of
    /// the pace and has no read waiting; another's twenty reads of ten
    /// kilobytes wait behind that read. The first comes back with one
    /// more.
    #[tokio::test(start_paused = true)]
    async fn a_question_that_leaves_the_line_and_comes_back_has_had_what_it_had() {
        let ms = Duration::from_millis;
        let pace = Pace::new(1 << 20, 0, Arc::default());
        let began = tokio::time::Instant::now();
        assert_eq!(pace.turn(100 << 10, 1).await, Duration::ZERO);
        let small: Vec<_> = (0..20).map(|_| sent_at(&pace, began, 10 << 10, 2)).collect();
        tokio::time::sleep(ms(100)).await;
        let back = sent_at(&pace, began, 100 << 10, 1).await.unwrap();
        // It has had 100 KiB and the other 10: the other is sent ten more
        // of its reads, and the eleventh as the smaller of two that have
        // had the same, before its read is, at 205 ms. Come back as one
        // that has had least, it would be sent behind one of them, at
        // 107 ms.
        assert!(back >= ms(202) && back <= ms(208), "{back:?}");
        drop(small);
    }

    #[tokio::test(start_paused = true)]
    async fn what_questions_that_have_left_had_is_kept_of_few_and_while_it_is_more_than_the_lines_own() {
        let pace = Pace::new(1 << 20, 0, Arc::default());
        // Two hundred questions are each sent a kilobyte, one after
        // another, and each has then had a kilobyte more than the line's
        // own. That is kept of no more of them than the line keeps: past
        // that its own is raised to what they had, which no question that
        // comes back or comes new gains by.
        for whose in 1..=200 {
            pace.turn(1 << 10, whose).await;
        }
        {
            let line = pace.line.lock().unwrap();
            assert!(line.left.len() <= KEPT && line.own >= 1 << 10, "{} kept, the line's own {}", line.left.len(), line.own);
            assert!(line.left.iter().all(|(_, had)| *had > line.own));
        }
        // A question is sent two reads of a tenth of a second. The line's
        // own comes to what it had had before the second, which is more
        // than any other had, and what is kept of the others is dropped.
        pace.turn(100 << 10, 201).await;
        pace.turn(100 << 10, 201).await;
        let line = pace.line.lock().unwrap();
        assert_eq!(line.left.iter().map(|(whose, _)| *whose).collect::<Vec<_>>(), [201]);
        assert!(line.waiting.is_empty());
    }

    /// A megabyte a second. One question has been sent four tenths of a
    /// second of the pace and its next two reads wait; and for three
    /// seconds a new question comes to wait every hundredth of a second
    /// with a read of 20 KiB, which is twice what the pace sends.
    #[tokio::test(start_paused = true)]
    async fn questions_that_come_one_after_another_do_not_keep_one_that_has_had_more_waiting_for_as_long_as_they_come() {
        let ms = Duration::from_millis;
        let reads = Arc::new(Reads::default());
        let pace = Pace::new(1 << 20, 0, reads.clone());
        let began = tokio::time::Instant::now();
        assert_eq!(pace.turn(400 << 10, 1).await, Duration::ZERO);
        let (waits, next) = (sent_at(&pace, began, 400 << 10, 1), sent_at(&pace, began, 400 << 10, 1));
        let come = tokio::spawn({
            let pace = pace.clone();
            async move {
                let mut came = Vec::new();
                for whose in 0..300 {
                    came.push(sent_at(&pace, began, 20 << 10, 100 + whose));
                    tokio::time::sleep(ms(10)).await;
                }
                came
            }
        });
        let sent = waits.await.unwrap();
        // Each that comes has had the least of those that wait, and the
        // one 400 KiB more: by what each has had, every one of them goes
        // before it for as long as they come. It is sent when a megabyte,
        // which this pace sends in a second, has been given past it to
        // questions that came after it: 52 of them, behind the 391 ms of
        // its first read, at 1,406 ms.
        assert!(sent >= ms(1400) && sent <= ms(1412), "{sent:?}");
        assert_eq!(reads.pace_passed.load(Relaxed), 1);
        // Its next read is passed from then, and not from when the first
        // was: 89 questions waited when it came to be the first, which
        // have had nothing and are sent their reads before it, and what
        // counts as given past it is the megabyte of the 52 that came
        // after. Behind the 391 ms of the read before it and those 141,
        // at 4,551 ms. Counted on from the first, it would be sent
        // behind the read before it, at 1,797 ms.
        let sent = next.await.unwrap();
        assert!(sent >= ms(4540) && sent <= ms(4562), "{sent:?}");
        assert_eq!(reads.pace_passed.load(Relaxed), 2);
        come.abort();
    }

    /// A megabyte a second. One question is sent three seconds of the
    /// pace in one read. Another comes to wait with four hundred reads of
    /// ten kilobytes, and then the first with one of ten more.
    #[tokio::test(start_paused = true)]
    async fn what_is_sent_to_a_question_that_waited_already_is_not_counted_as_given_past_a_read() {
        let ms = Duration::from_millis;
        let reads = Arc::new(Reads::default());
        let pace = Pace::new(1 << 20, 0, reads.clone());
        let began = tokio::time::Instant::now();
        assert_eq!(pace.turn(3 << 20, 1).await, Duration::ZERO);
        let small: Vec<_> = (0..400).map(|_| sent_at(&pace, began, 10 << 10, 2)).collect();
        tokio::time::sleep(ms(10)).await;
        let sent = sent_at(&pace, began, 10 << 10, 1).await.unwrap();
        // The other waited when this read came, and has had nothing where
        // this read's question has had three megabytes: it is sent what
        // brings it to that, 308 of its reads, behind the three seconds
        // of the first read, and this one then, at 6,008 ms. That is
        // three times what may be given past a read, and none of it is:
        // counted so, the read would be sent behind 103 of them, at
        // 4,006 ms.
        assert!(sent >= ms(6000) && sent <= ms(6016), "{sent:?}");
        assert_eq!(reads.pace_passed.load(Relaxed), 0);
        drop(small);
    }

    /// A megabyte a second. One question is sent two seconds of the pace
    /// in one read and two reads of it wait, of ten kilobytes each; then
    /// another comes to wait with four hundred reads of ten kilobytes,
    /// and no one waits for the first of the two any longer.
    #[tokio::test(start_paused = true)]
    async fn what_was_given_past_a_read_that_no_one_waits_for_stays_with_its_question() {
        let ms = Duration::from_millis;
        let reads = Arc::new(Reads::default());
        let pace = Pace::new(1 << 20, 0, reads.clone());
        let began = tokio::time::Instant::now();
        assert_eq!(pace.turn(2 << 20, 1).await, Duration::ZERO);
        let (let_go, behind) = (sent_at(&pace, began, 10 << 10, 1), sent_at(&pace, began, 10 << 10, 1));
        tokio::time::sleep(ms(10)).await;
        let small: Vec<_> = (0..400).map(|_| sent_at(&pace, began, 10 << 10, 2)).collect();
        // The other came to wait after the first of the two was its
        // question's first, and is sent 93 of its reads past it: nine
        // tenths of what may be. Then no one waits for that one.
        tokio::time::sleep(ms(2890)).await;
        let_go.abort();
        // What was given past it stays with its question: the read
        // behind it is sent for having been passed when the other has
        // been sent ten reads more, 103 in all, at 3,006 ms, with a
        // tenth of what may be given past itself. Counted from when it
        // came to be the first, nothing would be given past it, the
        // other having waited already: it would be sent when the other
        // had had the two megabytes that its own question has, 205
        // reads, at 4,002 ms.
        let sent = behind.await.unwrap();
        assert!(sent >= ms(3003) && sent <= ms(3009), "{sent:?}");
        assert_eq!(reads.pace_passed.load(Relaxed), 1);
        drop(small);
    }

    /// A megabyte a second, three seconds of which one question is sent
    /// as it comes. Another comes to wait with a read of two seconds and
    /// one of ten kilobytes; then the one that was sent the three
    /// seconds, with ten kilobytes; then a third with ten. When the
    /// read of two seconds has been sent, a fourth comes with one read
    /// of more than the pace sends in a second.
    #[tokio::test(start_paused = true)]
    async fn of_reads_passed_at_once_the_one_that_was_passed_longer_is_sent_first() {
        let ms = Duration::from_millis;
        let reads = Arc::new(Reads::default());
        let pace = Pace::new(1 << 20, 0, reads.clone());
        let began = tokio::time::Instant::now();
        assert_eq!(pace.turn(3 << 20, 2).await, Duration::ZERO);
        let (large, one) = (sent_at(&pace, began, 2 << 20, 1), sent_at(&pace, began, 10 << 10, 1));
        let other = sent_at(&pace, began, 10 << 10, 2);
        let third = sent_at(&pace, began, 10 << 10, 3);
        tokio::time::sleep(ms(3500)).await;
        // The third's read and then the large one have been sent, of
        // two questions that had had nothing the smaller read first. So
        // the one came to be its question's first when three questions
        // had come to wait, and the other has been its question's first
        // since two had.
        assert!(third.is_finished() && large.is_finished() && !one.is_finished() && !other.is_finished());
        let fourth = sent_at(&pace, began, 1100 << 10, 4);
        // The fourth has had nothing: its read is sent behind the large
        // one, at 5,010 ms. It is given past both small reads and is
        // more than may be, so both are passed at once. The other was
        // passed longer and is the next, at 6,084 ms, though its
        // question is the later of the two in the line and has had the
        // more; and then the one, at 6,094.
        let (fourth, other, one) = (fourth.await.unwrap(), other.await.unwrap(), one.await.unwrap());
        assert!(fourth >= ms(5007) && fourth <= ms(5013), "{fourth:?}");
        assert!(other >= ms(6081) && other <= ms(6087) && one >= ms(6091) && one <= ms(6097), "{other:?} {one:?}");
        assert_eq!(reads.pace_passed.load(Relaxed), 2);
    }

    /// A megabyte a second, one second of which one question is sent as
    /// it comes. Another comes to wait with a read of two seconds and
    /// one of ten kilobytes, and then the one that was sent the second,
    /// with ten kilobytes. When the read of two seconds has been sent, a
    /// third comes with one read of more than the pace sends in a
    /// second.
    #[tokio::test(start_paused = true)]
    async fn of_reads_passed_at_once_with_no_question_come_between_them_the_one_whose_question_came_to_wait_first_is_sent_first() {
        let ms = Duration::from_millis;
        let reads = Arc::new(Reads::default());
        let pace = Pace::new(1 << 20, 0, reads.clone());
        let began = tokio::time::Instant::now();
        assert_eq!(pace.turn(1 << 20, 2).await, Duration::ZERO);
        let (large, one) = (sent_at(&pace, began, 2 << 20, 1), sent_at(&pace, began, 10 << 10, 1));
        let other = sent_at(&pace, began, 10 << 10, 2);
        tokio::time::sleep(ms(1500)).await;
        // The large read has been sent, of the question that had had
        // nothing. The one came to be its question's first then, when
        // two questions had come to wait, and the other has been its
        // question's first since the second of them came.
        assert!(large.is_finished() && !one.is_finished() && !other.is_finished());
        let third = sent_at(&pace, began, 1100 << 10, 3);
        // The third has had nothing: its read is sent behind the large
        // one, at 3,000 ms, and both small reads are passed by it at
        // once. No question came to wait between the two, and the line
        // does not tell that the other has been its question's first
        // for a second longer: the one is the next, at 4,075 ms, its
        // question having come to wait first, though that has had two
        // megabytes and the other's one; and then the other, at 4,084.
        let (third, one, other) = (third.await.unwrap(), one.await.unwrap(), other.await.unwrap());
        assert!(third >= ms(2997) && third <= ms(3003), "{third:?}");
        assert!(one >= ms(4072) && one <= ms(4078) && other >= ms(4081) && other <= ms(4087), "{one:?} {other:?}");
        assert_eq!(reads.pace_passed.load(Relaxed), 2);
    }

    /// A megabyte a second. One question waits with reads of four
    /// megabytes, and for three hundred seconds a new question comes to
    /// wait every two with thirty-six reads of thirty kilobytes, a
    /// little more than may be given past a read: the first question is
    /// sent its reads for having been passed, one after another. Then
    /// no more come, and another question comes with reads of four
    /// megabytes.
    ///
    /// The property held is that the one that comes is not sent, before
    /// the first question's next reads, what the first was sent for
    /// having been passed: the two are sent a read each in turn from
    /// its first read. That is to hold whatever a read sent for having
    /// been passed is counted as, and the lines that hold it are marked
    /// as the property's. The lines marked as the rule's say the
    /// figures of the rule there is, that such a read is counted to its
    /// question as any is and the line's own comes to what the question
    /// had had before it ([`Paced::counts`]): under another rule they
    /// are others, and are to be changed with it.
    #[tokio::test(start_paused = true)]
    async fn the_next_question_to_come_is_not_sent_all_that_another_was_sent_for_having_been_passed_before_it() {
        let reads = Arc::new(Reads::default());
        let pace = Pace::new(1 << 20, 0, reads.clone());
        let began = tokio::time::Instant::now();
        let first: Vec<_> = (0..120).map(|_| sent_at(&pace, began, 4 << 20, 1)).collect();
        tokio::time::sleep(Duration::from_millis(10)).await;
        let mut short = Vec::new();
        for whose in 0..150 {
            short.extend((0..36).map(|_| sent_at(&pace, began, 30 << 10, 100 + whose)));
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
        let sent = first.iter().filter(|read| read.is_finished()).count();
        let passed = reads.pace_passed.load(Relaxed);
        let had = pace.line.lock().unwrap().waiting.iter().find(|asks| asks.whose == 1).map(|asks| asks.had);
        // The scenario's, under any rule: the first question's reads
        // were sent for having been passed, all but a few of them.
        assert!(sent >= 30 && passed >= 30, "{sent} of the first question's reads sent, {passed} for having been passed");
        // THE RULE'S: thirty-seven of the first question's reads have
        // been sent, all but the first of them for having been passed,
        // and each was counted to it: it has had 148 megabytes.
        assert_eq!((sent, passed, had), (37, 36, Some(148 << 20)));
        let mut second = (0..60).map(|_| sent_at(&pace, began, 4 << 20, 2)).collect::<Vec<_>>().into_iter();
        let mut first = first.into_iter().skip(sent);
        let (mut of_first, mut of_second) = (Vec::new(), Vec::new());
        for _ in 0..3 {
            of_first.push(first.next().unwrap().await.unwrap());
            of_second.push(second.next().unwrap().await.unwrap());
        }
        // THE RULE'S, in words alone: the one that comes is counted as
        // having had what the first had had before its last read, 144
        // megabytes, and the two are sent a read each in turn from its
        // first: its first three at 305.2, 314.2 and 322.2 s, the first
        // question's next two at 309.2 and 318.2. Were the line's own
        // left where it was at each read sent for having been passed,
        // it would be 11.4 megabytes, the one that comes would be
        // counted so, and when the first had been sent one read more
        // for having been passed the second would be sent thirty-six in
        // a row, 144 seconds of the pace, none of it counted as given
        // past the first's next, which would be sent at 454.2 s.
        //
        // THE PROPERTY'S, under any rule: the first question's next
        // read but one is sent before the third of the one that came;
        let times = format!("the first question's next reads at {of_first:?}, the first of the one that came at {of_second:?}");
        assert!(of_first[1] < of_second[2], "{times}");
        // and from the first read of the one that came, the two are
        // sent a read each in turn.
        let turns: Vec<_> = of_first.iter().filter(|at| **at > of_second[0]).collect();
        assert!(turns.len() >= 2 && of_second[0] < *turns[0] && *turns[0] < of_second[1] && of_second[1] < *turns[1] && *turns[1] < of_second[2], "{times}");
        drop(short);
    }

    /// A megabyte a second. One question is sent a tenth of a second of
    /// the pace; another's twenty reads of ten kilobytes wait behind
    /// that read, and one more of the first, which no one waits for when
    /// its turn comes. The first comes back with another.
    #[tokio::test(start_paused = true)]
    async fn a_question_whose_reads_that_waited_were_all_let_go_of_comes_back_with_what_it_had() {
        let ms = Duration::from_millis;
        let pace = Pace::new(1 << 20, 0, Arc::default());
        let began = tokio::time::Instant::now();
        assert_eq!(pace.turn(100 << 10, 1).await, Duration::ZERO);
        let small: Vec<_> = (0..20).map(|_| sent_at(&pace, began, 10 << 10, 2)).collect();
        let let_go = sent_at(&pace, began, 100 << 10, 1);
        tokio::time::sleep(ms(20)).await;
        let_go.abort();
        tokio::time::sleep(ms(80)).await;
        // The first question has left the line with the read no one
        // waited for, and what it had is kept as of one sent its last.
        let kept = pace.line.lock().unwrap().left.clone();
        // It has had 100 KiB and the other 10: its read is sent when the
        // other has had as much and one read more, the smaller of two
        // that have had the same, at 205 ms. Had what it had gone with
        // the read, it would come back as one that has had least, and
        // be sent behind one of the other's, at 107 ms.
        let back = sent_at(&pace, began, 100 << 10, 1).await.unwrap();
        assert!(back >= ms(202) && back <= ms(208), "{back:?}");
        assert_eq!(kept, [(1, 100 << 10)]);
        drop(small);
    }

    /// A megabyte a second. One question has been sent a tenth of a
    /// second of the pace and asks for six more at once; another asks for
    /// five reads of a kilobyte, one of four tenths of a second, and a
    /// kilobyte more.
    #[tokio::test(start_paused = true)]
    async fn a_large_read_after_small_ones_is_sent_in_its_questions_turn_and_what_follows_it_waits_until_the_other_has_had_as_much() {
        let ms = Duration::from_millis;
        let pace = Pace::new(1 << 20, 0, Arc::default());
        let began = tokio::time::Instant::now();
        let _other: Vec<_> = (0..7).map(|_| sent_at(&pace, began, 100 << 10, 1)).collect();
        let reads: Vec<_> = [1, 1, 1, 1, 1, 400, 1].into_iter().map(|kib| sent_at(&pace, began, kib << 10, 2)).collect();
        let mut sent = Vec::new();
        for read in reads {
            sent.push(read.await.unwrap());
        }
        // The large read goes behind its question's five kilobytes, at
        // 103 ms: its question has had 5 KiB to the other's 100. Then it
        // has had 405 KiB, and its last kilobyte waits until the other
        // has had more, which is four of the other's reads: at 884 ms.
        assert!(sent[5] >= ms(100) && sent[5] <= ms(105) && sent[6] >= ms(880) && sent[6] <= ms(888), "{sent:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_read_that_stops_waiting_at_the_pace_takes_no_turn() {
        let ms = Duration::from_millis;
        let pace = Pace::new(1 << 20, 0, Arc::default());
        // A fifth of a second of the line, and behind it a read let go of before its turn.
        assert_eq!(pace.turn(200 << 10, 1).await, Duration::ZERO);
        let let_go = tokio::spawn({
            let pace = pace.clone();
            async move { pace.turn(800 << 10, 1).await }
        });
        tokio::time::sleep(ms(20)).await;
        let_go.abort();
        // The next waits for what was sent, which has 175 ms of its 195
        // left, and not for what was let go of, which is 781 ms more.
        let waited = pace.turn(1 << 10, 2).await;
        assert!(waited >= ms(170) && waited <= ms(180), "{waited:?}");
    }

    /// The same, where what waits for the read is not let go of: it is
    /// told to end and no thread comes to end it, as on the long
    /// questions' own threads when they are all at other work. The read
    /// stands in the line as one that waits.
    #[tokio::test(start_paused = true)]
    async fn a_read_of_a_reading_let_go_of_takes_no_turn_though_nothing_has_ended_what_waits_for_it() {
        let ms = Duration::from_millis;
        let reading: Arc<crate::parquet_io::Reading> = Arc::default();
        let reads: Arc<Reads> = Arc::default();
        let pace = Pace::new(1 << 20, 0, reads.clone());
        // A fifth of a second of the line, and behind it a scan's read:
        // polled once and no more.
        assert_eq!(pace.turn(200 << 10, 1).await, Duration::ZERO);
        let mut unpolled = Box::pin(pace.turn_of(800 << 10, 1, Some(&reading)));
        assert!(tokio::time::timeout(ms(20), unpolled.as_mut()).await.is_err());
        assert_eq!(reads.scans_reads_with_a_turn(), 1);
        // Its reading is let go of: the read is in the line still, and
        // has no turn there.
        reading.let_go(None);
        assert_eq!((reads.scans_reads_with_a_turn(), pace.line.lock().unwrap().waiting.len()), (0, 1));
        // The next waits for what was sent, which has 175 ms of its 195
        // left, and not for the read no one waits for, which is 781 ms
        // more.
        let waited = pace.turn(1 << 10, 2).await;
        assert!(waited >= ms(170) && waited <= ms(180), "{waited:?}");
        // Come to at last, the read hears that it is not to be sent; and
        // one that comes for that reading is turned away.
        assert_eq!(unpolled.await, None);
        assert_eq!(pace.turn_of(1 << 10, 1, Some(&reading)).await, None);
        assert!(pace.line.lock().unwrap().waiting.is_empty());
    }

    /// The two together: the reads that wait are sent by what each
    /// question has had, and a read no one waits for is passed and is
    /// not counted.
    #[tokio::test(start_paused = true)]
    async fn a_read_of_a_reading_let_go_of_is_passed_and_is_not_counted_to_its_question() {
        let ms = Duration::from_millis;
        let reading: Arc<crate::parquet_io::Reading> = Arc::default();
        let pace = Pace::new(1 << 20, 0, Arc::default());
        let began = tokio::time::Instant::now();
        // A tenth of a second of the pace is taken by a read of the one
        // question. Behind it wait, of that question, a scan's read of
        // three tenths, polled once and no more, and two of a tenth; and
        // of another, one of 150 KiB and two of a tenth.
        assert_eq!(pace.turn(100 << 10, 1).await, Duration::ZERO);
        let mut unpolled = Box::pin(pace.turn_of(300 << 10, 1, Some(&reading)));
        assert!(tokio::time::timeout(ms(1), unpolled.as_mut()).await.is_err());
        let one: Vec<_> = (0..2).map(|_| sent_at(&pace, began, 100 << 10, 1)).collect();
        let other: Vec<_> = [150, 100, 100].into_iter().map(|kib| sent_at(&pace, began, kib << 10, 2)).collect();
        tokio::time::sleep(ms(20)).await;
        // The scan's reading is let go of.
        reading.let_go(None);
        let (mut of_one, mut of_other) = (Vec::new(), Vec::new());
        for read in one {
            of_one.push(read.await.unwrap());
        }
        for read in other {
            of_other.push(read.await.unwrap());
        }
        // The other has had nothing and its first goes behind what was
        // sent, at 98 ms. Then the one has had 100 KiB to the other's
        // 150, and its next that is waited for is sent, at 244 ms: the
        // scan's read is passed and has none of the pace's time, which
        // is 293 ms. Then 200 KiB to 150, 200 to 250 and 300 to 250: the
        // other's at 342 ms, the one's at 439, the other's at 537. Were
        // the scan's 300 KiB counted to the one, the other's last would
        // go before the one's.
        assert!(of_other[0] >= ms(95) && of_other[0] <= ms(100) && of_one[0] >= ms(242) && of_one[0] <= ms(248), "{of_one:?} {of_other:?}");
        assert!(of_other[1] >= ms(339) && of_other[1] <= ms(345) && of_one[1] >= ms(437) && of_one[1] <= ms(443) && of_other[2] >= ms(535) && of_other[2] <= ms(541), "{of_one:?} {of_other:?}");
        // Come to at last, the scan's read hears that it is not to be sent.
        assert_eq!(unpolled.await, None);
    }

    /// A megabyte a second, and a tenth of a second of it at once. The
    /// task that gives the reads their times is this test, which comes
    /// late, as a task on threads that are busy.
    #[tokio::test(start_paused = true)]
    async fn a_read_that_waited_for_its_time_counts_the_wait_though_the_time_is_no_later_than_it_came() {
        let ms = Duration::from_millis;
        let pace = Pace::new(1 << 20, 100 << 10, Arc::default());
        pace.line.lock().unwrap().turning = true;
        let asked = |bytes: u64, whose: usize| {
            let pace = pace.clone();
            tokio::spawn(async move { pace.turn(bytes, whose).await })
        };
        // 49 ms of the pace are taken, and a read waits behind them.
        assert_eq!(pace.turn(50 << 10, 1).await, Duration::ZERO);
        let first = asked(1 << 10, 1);
        tokio::time::sleep(ms(60)).await;
        // The line's time is past and no task has come. Another
        // question's read comes and waits too: its question has had
        // nothing, where the other's has had the 49 ms.
        let second = asked(1 << 10, 2);
        tokio::time::sleep(ms(30)).await;
        // The task comes, 41 ms late, which the burst makes up for: the
        // two are given the times that would have been theirs, the
        // second's 49 ms, as the read of the one that has had least, and
        // the first's 50, each of which is before the second came.
        assert_eq!(pace.line.lock().unwrap().gives(tokio::time::Instant::now(), &pace), None);
        // Each waited from when it came until then: 90 ms and 30. The
        // second is not one that was sent as it came.
        let (first, second) = (first.await.unwrap(), second.await.unwrap());
        assert!(first >= ms(88) && first <= ms(92) && second >= ms(28) && second <= ms(32), "{first:?} {second:?}");
        // One that is sent as it comes waited for nothing.
        tokio::time::sleep(ms(60)).await;
        pace.line.lock().unwrap().turning = false;
        assert_eq!(pace.turn(1 << 10, 3).await, Duration::ZERO);
    }

    /// A megabyte a second. A scan's reads go through the store as the
    /// scan's reading reads it.
    #[tokio::test(start_paused = true)]
    async fn a_scans_read_says_which_reading_it_is_of_and_is_not_sent_once_that_is_let_go_of() {
        let ms = Duration::from_millis;
        let (inner, key) = (InMemory::new(), Path::from("a"));
        inner.put(&key, PutPayload::from(vec![7u8; 300 << 10])).await.unwrap();
        let reads = Arc::new(Reads::default());
        let counted: Arc<dyn ObjectStore> = Arc::new(Counted::new(Arc::new(inner), reads.clone()).with_pace(Some(1 << 20), 0));
        let reading: Arc<crate::parquet_io::Reading> = Arc::default();
        let scanning = Scanning::new(counted.clone(), reading.clone());
        // It is named as the store it reads, under which what is kept of
        // an object is kept.
        assert_eq!(scanning.to_string(), counted.to_string());
        // A fifth of a second of the pace is taken by a read of the scan,
        // and its next waits behind that: polled once and no more.
        assert_eq!(scanning.get_range(&key, 0..200 << 10).await.unwrap().len(), 200 << 10);
        let mut unpolled = Box::pin(scanning.get_range(&key, 0..100 << 10));
        assert!(tokio::time::timeout(ms(20), unpolled.as_mut()).await.is_err());
        // The reading is let go of. Another's read waits for what was
        // sent and not for the scan's 98 ms more;
        reading.let_go(None);
        let began = tokio::time::Instant::now();
        assert_eq!(&counted.get_range(&key, 0..3).await.unwrap()[..], &[7u8; 3][..]);
        let waited = began.elapsed();
        assert!(waited >= ms(170) && waited <= ms(180), "{waited:?}");
        // the scan's read is not sent when it is come to, nor is one
        // that comes then: neither is among the bytes asked of the store.
        assert!(unpolled.await.is_err());
        assert!(scanning.get_range(&key, 0..3).await.is_err());
        assert_eq!(reads.bytes.load(Relaxed), (200 << 10) + 3);
        // Nor is either counted as a request: the two that were sent
        // are.
        assert_eq!(reads.gets.load(Relaxed), 2);
    }

    /// A runtime of one thread, as the reader's or a question's own.
    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap()
    }

    #[test]
    fn the_reads_times_are_given_on_the_runtime_the_reader_says_and_not_where_one_first_waited() {
        // Two runtimes, and the reader has said the second is where its
        // questions are answered.
        let (first, second) = (tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap(), runtime());
        let reads = Arc::new(Reads::default());
        reads.home.set(second.handle().clone()).unwrap();
        let pace = Pace::new(1 << 20, 0, reads.clone());
        // Reads that come on the first wait at the pace, and then its
        // thread does nothing more: as threads the processor is not given
        // to do.
        let waiting: Vec<_> = first.block_on(async {
            let waiting: Vec<_> = (0..40).map(|_| tokio::spawn({
                let pace = pace.clone();
                async move { pace.turn(100 << 10, 1).await }
            })).collect();
            tokio::time::sleep(Duration::from_millis(20)).await;
            waiting
        });
        assert!(pace.line.lock().unwrap().turning);
        // A read that comes on the second has its time all the same,
        // behind one read of the question that waits and no more: two
        // tenths of a second, where the forty take four seconds. These
        // two tests are of two runtimes, and a stepped clock is one
        // runtime's: they go by the machine's, and what they wait for is
        // either there in a fraction of the time they allow or never.
        let waited = second.block_on(async { tokio::time::timeout(Duration::from_secs(5), pace.turn(1 << 10, 2)).await }).expect("a time for the read");
        assert!(waited < Duration::from_secs(2), "{waited:?}");
        assert!(!pace.home_gone.load(Relaxed));
        drop(waiting);
    }

    #[test]
    fn reads_that_wait_at_the_pace_have_their_times_when_the_runtime_that_gave_them_ends() {
        let (first, second) = (runtime(), runtime());
        // The reader has said nothing: the times are given where a read first waits,
        let pace = Pace::new(1 << 20, 0, Arc::default());
        let asked = |on: &tokio::runtime::Runtime, bytes: u64, whose: usize| {
            let pace = pace.clone();
            on.spawn(async move { pace.turn(bytes, whose).await })
        };
        let ends = [asked(&first, 100 << 10, 1), asked(&first, 100 << 10, 1)];
        std::thread::sleep(Duration::from_millis(20));
        let read = asked(&second, 1 << 10, 2);
        std::thread::sleep(Duration::from_millis(20));
        assert!(pace.line.lock().unwrap().turning);
        // and that runtime ends with reads waiting, its own and another's.
        drop(first);
        drop(ends);
        let waited = second.block_on(async { tokio::time::timeout(Duration::from_secs(5), read).await }).expect("a time for the read whose runtime is there").unwrap();
        assert!(waited < Duration::from_secs(2), "{waited:?}");
        assert!(!pace.line.lock().unwrap().turning);
        // The next that waits has its time from a runtime that is there.
        let (_sent, next) = (asked(&second, 200 << 10, 2), asked(&second, 1 << 10, 3));
        let waited = second.block_on(async { tokio::time::timeout(Duration::from_secs(5), next).await }).expect("a time for the next read").unwrap();
        assert!(waited < Duration::from_secs(2), "{waited:?}");

        // The same where the reader said which runtime, and that one has
        // ended: the task it will not run gives the times as it is let go.
        let ended = runtime();
        let reads = Arc::new(Reads::default());
        reads.home.set(ended.handle().clone()).unwrap();
        drop(ended);
        let pace = Pace::new(1 << 20, 0, reads);
        let waited = second.block_on(async {
            assert_eq!(pace.turn(100 << 10, 1).await, Duration::ZERO);
            tokio::time::timeout(Duration::from_secs(5), pace.turn(1 << 10, 1)).await
        });
        let waited = waited.expect("a time for the read though home has ended");
        assert!(waited > Duration::from_millis(50) && waited < Duration::from_secs(2), "{waited:?}");
        assert!(pace.home_gone.load(Relaxed) && !pace.line.lock().unwrap().turning);
        // And then from the runtime the read is on.
        let waited = second.block_on(async {
            tokio::time::sleep(Duration::from_millis(20)).await;
            assert_eq!(pace.turn(100 << 10, 1).await, Duration::ZERO);
            tokio::time::timeout(Duration::from_secs(5), pace.turn(1 << 10, 1)).await
        });
        assert!(waited.expect("a time from the runtime that is there") < Duration::from_secs(2));
    }

    #[tokio::test(start_paused = true)]
    async fn a_task_that_gives_the_times_late_is_counted() {
        let ms = Duration::from_millis;
        // A megabyte a second, and a tenth of a second of it at once.
        let reads = Arc::new(Reads::default());
        let pace = Pace::new(1 << 20, 100 << 10, reads.clone());
        // Three tenths of a second of the pace are taken, and a read waits behind them.
        assert_eq!(pace.turn(300 << 10, 1).await, Duration::ZERO);
        let waits = tokio::spawn({
            let pace = pace.clone();
            async move { pace.turn(1 << 10, 1).await }
        });
        tokio::time::sleep(ms(20)).await;
        assert!(pace.line.lock().unwrap().turning);
        // Half a second goes by in which nothing is run, as on threads
        // that do something else: the task that gives the read its time
        // comes at 520 ms where the line stood at 293, which is 227 ms
        // late, and the burst makes up for 98 of them.
        tokio::time::advance(ms(500)).await;
        let waited = waits.await.unwrap();
        let late = Duration::from_nanos(reads.pace_late_ns.load(Relaxed));
        assert!(waited >= ms(515) && waited <= ms(525), "{waited:?}");
        assert!(late >= ms(125) && late <= ms(135), "{late:?}");
        // In time, nothing is counted.
        tokio::time::sleep(ms(20)).await;
        assert_eq!(pace.turn(300 << 10, 1).await, Duration::ZERO);
        let waited = pace.turn(1 << 10, 1).await;
        assert!(waited >= ms(190) && waited <= ms(200), "{waited:?}");
        assert_eq!(Duration::from_nanos(reads.pace_late_ns.load(Relaxed)), late);
    }

    /// A megabyte a second, and three askers: two questions and one that
    /// says nothing.
    #[tokio::test(start_paused = true)]
    async fn a_read_says_whose_it_is_and_is_read_as_before() {
        let (inner, key) = (InMemory::new(), Path::from("a"));
        inner.put(&key, PutPayload::from(vec![7u8; 300 << 10])).await.unwrap();
        let reads = Arc::new(Reads::default());
        let counted: Arc<dyn ObjectStore> = Arc::new(Counted::new(Arc::new(inner), reads.clone()).with_pace(Some(1 << 20), 0));
        let lanes = crate::lanes::Lanes::none();
        let (one, other) = (Asking::new(counted.clone(), lanes.question()), Asking::new(counted.clone(), lanes.question()));
        // A fifth of a second of the pace is taken by a read of the one
        // question, and behind it wait a read of each and one of neither.
        assert_eq!(one.get_range(&key, 0..200 << 10).await.unwrap().len(), 200 << 10);
        let (first, second, neither) = tokio::join!(one.get_range(&key, 0..100 << 10), other.get_range(&key, 2..6), counted.get_range(&key, 0..3));
        assert_eq!((first.unwrap().len(), &second.unwrap()[..], &neither.unwrap()[..]), (100 << 10, &[7u8; 4][..], &[7u8; 3][..]));
        assert_eq!((reads.gets.load(Relaxed), reads.bytes.load(Relaxed)), (4, (300 << 10) + 7));
        // The pace was told whose each was: three askers' reads waited at
        // it at once, where reads that say nothing are one asker's.
        assert_eq!(reads.pace_questions_most.load(Relaxed), 3);
    }

    /// A table's pace keeps what a question had by the question's number
    /// ([`crate::lanes::Question::number`]), which is what a read tells
    /// it, and not by where the question is: another is often begun
    /// there when it has ended, and would come to wait with what it had.
    #[tokio::test(start_paused = true)]
    async fn a_read_tells_the_pace_its_questions_number() {
        let (inner, key) = (InMemory::new(), Path::from("a"));
        inner.put(&key, PutPayload::from(vec![7u8; 300 << 10])).await.unwrap();
        let reads = Arc::new(Reads::default());
        let counted: Arc<dyn ObjectStore> = Arc::new(Counted::new(Arc::new(inner), reads.clone()).with_pace(Some(1 << 20), 0));
        let question = crate::lanes::Lanes::none().question();
        let asking = Asking::new(counted.clone(), question.clone());
        // A read of the question is sent as it comes: what the question
        // has had is kept under its number.
        assert_eq!(asking.get_range(&key, 0..200 << 10).await.unwrap().len(), 200 << 10);
        let pace = reads.paces.lock().unwrap().iter().find_map(std::sync::Weak::upgrade).expect("the pace");
        assert_eq!(pace.line.lock().unwrap().left, [(question.number(), 200 << 10)]);
        // And one that names no question, when the pace has come to
        // it, under 0, which is no question's number.
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(counted.get_range(&key, 0..300 << 10).await.unwrap().len(), 300 << 10);
        let mut left = pace.line.lock().unwrap().left.clone();
        left.sort();
        assert_eq!(left, [(0, 300 << 10), (question.number(), 200 << 10)]);
    }

    #[tokio::test]
    async fn a_read_is_counted_to_the_question_it_says_it_is_of() {
        use crate::lanes::{Lanes, Settings, LONG, SHORT};
        let (inner, key) = (InMemory::new(), Path::from("a"));
        inner.put(&key, PutPayload::from_static(b"0123456789")).await.unwrap();
        let reads = Arc::new(Reads::default());
        let counted: Arc<dyn ObjectStore> = Arc::new(Counted::new(Arc::new(inner), reads.clone()).with_pace(Some(1 << 30), 1 << 20));
        let lanes = Lanes::new(Settings { long_bytes: 6, ..Settings::default() }).unwrap();
        let (one, other) = (lanes.question(), lanes.question());
        let asking = Asking::new(counted.clone(), one.clone());
        assert_eq!(&asking.get_range(&key, 0..4).await.unwrap()[..], b"0123");
        assert_eq!((one.bytes_read(), one.is_long(), other.bytes_read()), (4, false, 0));
        // Past what makes a question long, its reads are a long question's.
        assert_eq!(&asking.get_range(&key, 4..8).await.unwrap()[..], b"4567");
        assert!(one.is_long());
        assert_eq!(&asking.get_range(&key, 8..10).await.unwrap()[..], b"89");
        let by = &lanes.counted.bytes;
        assert_eq!((by[SHORT].load(Relaxed), by[LONG].load(Relaxed), one.bytes_read()), (8, 2, 10));
        // A read that names no question is counted to none, and the
        // store's own count has them all.
        assert_eq!(&counted.get_range(&key, 0..3).await.unwrap()[..], b"012");
        assert_eq!((by[SHORT].load(Relaxed) + by[LONG].load(Relaxed), reads.bytes.load(Relaxed)), (10, 13));
    }

    #[tokio::test]
    async fn a_slow_read_is_sent_again_and_the_first_to_finish_used() {
        let (store, reads, key) = counted(Duration::from_secs(30), false, Some(Duration::from_millis(20))).await;
        let started = Instant::now();
        assert_eq!(&store.get_range(&key, 2..6).await.unwrap()[..], b"2345");
        assert!(started.elapsed() < Duration::from_secs(10));
        assert_eq!((reads.gets.load(Relaxed), reads.second.load(Relaxed), reads.second_won.load(Relaxed)), (2, 1, 1));
        // A read that is in time is sent once.
        assert_eq!(&store.get_range(&key, 0..3).await.unwrap()[..], b"012");
        assert_eq!((reads.gets.load(Relaxed), reads.second.load(Relaxed), reads.bytes.load(Relaxed)), (3, 1, 7));
    }

    #[test]
    fn a_slow_read_is_told_from_what_recent_reads_took() {
        let (ms, most) = (Duration::from_millis, Duration::from_millis(60));
        let sooner = Sooner::new(90);
        // Reads that go out together and take so long each, in microseconds.
        let wave = |took: &[u64]| {
            let out: Vec<Out> = took.iter().map(|_| sooner.sent()).collect();
            took.iter().for_each(|us| sooner.note(Duration::from_micros(*us)));
            drop(out);
        };
        // Nothing is known yet: the longest wait.
        assert_eq!(sooner.after(most), most);
        wave(&vec![20_000; RECENT_MIN - 1]);
        assert_eq!(sooner.after(most), most);
        // Reads that all take the same: a quarter longer than the usual one.
        wave(&[20_000]);
        assert_eq!(sooner.after(most), ms(25));
        // One in five slow: what nine in ten took less than.
        wave(&(0..RECENT).map(|n| if n % 5 == 0 { 45_000 } else { 20_000 }).collect::<Vec<u64>>());
        assert_eq!(sooner.after(most), ms(45));
        // A store slow for every read: never later than the longest wait.
        wave(&vec![500_000; RECENT]);
        assert_eq!(sooner.after(most), most);
        // And a store in memory: never sooner than the soonest.
        wave(&vec![30; RECENT]);
        assert_eq!(sooner.after(most), SOONEST);
        assert_eq!(sooner.after(ms(2)), ms(2));
    }

    #[test]
    fn the_fastest_reads_of_a_wave_do_not_make_the_rest_of_it_slow() {
        let (ms, most) = (Duration::from_millis, Duration::from_millis(60));
        let sooner = Sooner::new(90);
        let mut out: Vec<Out> = (0..RECENT).map(|_| sooner.sent()).collect();
        (0..RECENT).for_each(|_| sooner.note(ms(32)));
        out.clear();
        assert_eq!(sooner.after(most), ms(40));
        // A thousand reads go out together. Nine hundred end in 10 ms: with
        // the rest still out, a slow read is what it was.
        out.extend((0..1000).map(|_| sooner.sent()));
        (0..900).for_each(|_| sooner.note(ms(10)));
        out.truncate(100);
        assert_eq!(sooner.after(most), ms(40));
        // The rest end in 50 ms and none is out: of the thousand, nine in
        // ten took less.
        (0..100).for_each(|_| sooner.note(ms(50)));
        out.clear();
        assert_eq!(sooner.after(most), ms(50));
        // A read dropped before it ended is no longer out either.
        let dropped = sooner.sent();
        wave_of(&sooner, &[20_000; RECENT]);
        assert_eq!(sooner.after(most), ms(50));
        drop(dropped);
        assert_eq!(sooner.after(most), ms(25));
    }

    fn wave_of(sooner: &Sooner, took: &[u64]) {
        let out: Vec<Out> = took.iter().map(|_| sooner.sent()).collect();
        took.iter().for_each(|us| sooner.note(Duration::from_micros(*us)));
        drop(out);
    }

    #[tokio::test]
    async fn a_second_request_answers_when_the_first_fails_late() {
        let (store, reads, key) = counted(Duration::from_millis(100), true, Some(Duration::from_millis(20))).await;
        assert_eq!(&store.get_range(&key, 0..4).await.unwrap()[..], b"0123");
        assert_eq!((reads.gets.load(Relaxed), reads.second.load(Relaxed)), (2, 1));
    }

    #[tokio::test]
    async fn without_a_second_request_a_read_waits_and_a_failure_is_the_callers() {
        let (store, reads, key) = counted(Duration::from_millis(60), false, None).await;
        let started = Instant::now();
        assert_eq!(&store.get_range(&key, 0..4).await.unwrap()[..], b"0123");
        assert!(started.elapsed() >= Duration::from_millis(60));
        assert_eq!((reads.gets.load(Relaxed), reads.second.load(Relaxed), reads.slow[0].load(Relaxed)), (1, 0, 1));

        let (store, _, key) = counted(Duration::ZERO, true, None).await;
        assert!(store.get_range(&key, 0..4).await.is_err());
        // Nor is a whole object read twice, which a second request is not for.
        let (store, reads, key) = counted(Duration::from_millis(60), false, Some(Duration::from_millis(20))).await;
        assert_eq!(&store.get(&key).await.unwrap().bytes().await.unwrap()[..], b"0123456789");
        assert_eq!((reads.gets.load(Relaxed), reads.second.load(Relaxed)), (1, 0));
    }
}
