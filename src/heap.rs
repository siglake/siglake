//! How much of a program's memory its own code holds, and how much the
//! allocator holds beside that.
//!
//! The programs allocate through mimalloc. What the system counts as a
//! process's memory (`rss_bytes`) is what the allocator has taken from the
//! system and not given back, and that is more than what the program has
//! allocated and not freed: a freed block stays with the thread that
//! allocated it for a while, one freed by another thread returns to its
//! page only when the first thread next looks there, and the allocator
//! gives pages back to the system some time after they empty, when a
//! thread next gives it the occasion ([`collect`]).
//!
//! Two figures in `/stats` tell the two apart:
//!
//! - `heap_committed_bytes`: what the allocator says it holds of the
//!   system's memory. Always there. On Linux it goes on counting what
//!   the allocator has given back, which it does there by telling the
//!   system that it does not need the pages while it keeps them mapped:
//!   the figure falls only where memory is unmapped, and what the
//!   process holds is `rss_bytes`.
//! - `heap_live_bytes`: the bytes allocated and not yet freed, by the sizes
//!   that were asked for (the allocator rounds each up to a size of its
//!   own, by an eighth at the most for all but the largest). Counted only
//!   when the program is started with `SIGLAKE_HEAP_COUNT=1`, and zero
//!   otherwise: every allocation and every free then adds to a counter.
//!
//! What is committed and not live is the allocator's (on Linux: what is
//! resident and not live); what is live is the program's, and the other
//! gauges say whose within it.
//!
//! Where the gauges do not say, the allocations themselves can: started
//! with `SIGLAKE_HEAP_SITES=<bytes>`, a program remembers every allocation
//! of at least so many bytes with the calls that led to it, until it is
//! freed, and `GET /heap` on the server lists the places whose blocks hold
//! the most ([`sites`]; `scripts/heap_sites.py` puts names to them). Each
//! such allocation walks the stack and takes a lock, so this is for
//! finding out, not for running.

use std::alloc::{GlobalAlloc, Layout};
use std::cell::Cell;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering::Relaxed};
use std::sync::{Mutex, PoisonError};

/// The variable that has allocations counted.
pub const VARIABLE: &str = "SIGLAKE_HEAP_COUNT";
/// The variable that has the large ones remembered with where they were
/// made: the least bytes of one.
pub const SITES_VARIABLE: &str = "SIGLAKE_HEAP_SITES";

/// mimalloc, with every allocation counted while [`count`] is on.
pub struct Counted(mimalloc::MiMalloc);

impl Counted {
    pub const fn new() -> Counted {
        Counted(mimalloc::MiMalloc)
    }
}

impl Default for Counted {
    fn default() -> Counted {
        Counted::new()
    }
}

/// A counter on a cache line of its own: the threads are spread over
/// several, so that counting does not have them wait for one another.
#[repr(align(128))]
struct Lane(AtomicI64);

const LANES: usize = 64;
static LIVE: [Lane; LANES] = [const { Lane(AtomicI64::new(0)) }; LANES];
static ON: AtomicBool = AtomicBool::new(false);
static NEXT: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    /// This thread's lane, once it has one. Nothing to initialise and
    /// nothing to drop: it may be read from within the allocator.
    static LANE: Cell<usize> = const { Cell::new(usize::MAX) };
}

#[inline]
fn add(bytes: i64) {
    let lane = LANE
        .try_with(|lane| {
            let mut at = lane.get();
            if at == usize::MAX {
                at = NEXT.fetch_add(1, Relaxed) % LANES;
                lane.set(at);
            }
            at
        })
        .unwrap_or(0);
    LIVE[lane].0.fetch_add(bytes, Relaxed);
}

/// The least bytes of an allocation that is remembered: none is, told
/// nothing.
static SITES_FROM: AtomicUsize = AtomicUsize::new(usize::MAX);
/// No fewer than this, so that what remembering allocates is never itself
/// remembered: the nodes of the maps below and a place's few dozen words.
const SITES_LEAST: usize = 4096;
/// The calls kept of each place, from the one that allocated outward.
const FRAMES: usize = 48;

/// The remembered blocks that are live, by address: bytes and place. In
/// several maps, so that threads seldom wait for one another.
type Blocks = Mutex<BTreeMap<usize, (usize, u32)>>;
const SHARDS: usize = 64;
static BLOCKS: [Blocks; SHARDS] = [const { Mutex::new(BTreeMap::new()) }; SHARDS];
/// The places allocations were made from, by a hash of their calls: a
/// number each, and the calls as return addresses.
static PLACES: Mutex<BTreeMap<u64, (u32, Vec<usize>)>> = Mutex::new(BTreeMap::new());

fn blocks_of(block: *mut u8) -> std::sync::MutexGuard<'static, BTreeMap<usize, (usize, u32)>> {
    // Blocks this large are whole pages apart.
    BLOCKS[(block as usize >> 12) % SHARDS].lock().unwrap_or_else(PoisonError::into_inner)
}

/// Remember a block just allocated, with the calls that led here.
#[cold]
fn remember(block: *mut u8, bytes: usize) {
    let mut calls = [std::ptr::null_mut::<libc::c_void>(); FRAMES];
    let n = unsafe { libc::backtrace(calls.as_mut_ptr(), FRAMES as libc::c_int) }.max(0) as usize;
    let calls = &calls[..n.min(FRAMES)];
    let hash = calls.iter().fold(0xcbf2_9ce4_8422_2325u64, |hash, call| (hash ^ *call as u64).wrapping_mul(0x0100_0000_01b3));
    let place = {
        let mut places = PLACES.lock().unwrap_or_else(PoisonError::into_inner);
        let next = places.len() as u32;
        places.entry(hash).or_insert_with(|| (next, calls.iter().map(|call| *call as usize).collect())).0
    };
    blocks_of(block).insert(block as usize, (bytes, place));
}

/// Forget a block about to be freed: before it is, so that whoever is
/// given its address next is not forgotten in its stead.
#[cold]
fn forget(block: *mut u8) {
    blocks_of(block).remove(&(block as usize));
}

unsafe impl GlobalAlloc for Counted {
    #[inline]
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let block = unsafe { self.0.alloc(layout) };
        if ON.load(Relaxed) && !block.is_null() {
            add(layout.size() as i64);
            if layout.size() >= SITES_FROM.load(Relaxed) {
                remember(block, layout.size());
            }
        }
        block
    }

    #[inline]
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let block = unsafe { self.0.alloc_zeroed(layout) };
        if ON.load(Relaxed) && !block.is_null() {
            add(layout.size() as i64);
            if layout.size() >= SITES_FROM.load(Relaxed) {
                remember(block, layout.size());
            }
        }
        block
    }

    #[inline]
    unsafe fn dealloc(&self, block: *mut u8, layout: Layout) {
        if ON.load(Relaxed) {
            add(-(layout.size() as i64));
            if layout.size() >= SITES_FROM.load(Relaxed) {
                forget(block);
            }
        }
        unsafe { self.0.dealloc(block, layout) }
    }

    #[inline]
    unsafe fn realloc(&self, block: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let on = ON.load(Relaxed);
        let from = SITES_FROM.load(Relaxed);
        if on && layout.size() >= from {
            forget(block);
        }
        let moved = unsafe { self.0.realloc(block, layout, new_size) };
        if on && !moved.is_null() {
            add(new_size as i64 - layout.size() as i64);
            if new_size >= from {
                remember(moved, new_size);
            }
        }
        moved
    }
}

/// Count allocations from here on, when the environment asks for it. Called
/// first thing by a program: what was allocated before is not counted, and
/// freeing it is, so the earlier the nearer the count.
pub fn count_if_asked() {
    if std::env::var(VARIABLE).is_ok_and(|said| !matches!(said.trim(), "" | "0" | "false")) {
        ON.store(true, Relaxed);
    }
    // Remembering counts as well: the two are read together.
    if let Some(from) = std::env::var(SITES_VARIABLE).ok().and_then(|said| said.trim().parse::<usize>().ok()).filter(|from| *from > 0) {
        SITES_FROM.store(from.max(SITES_LEAST), Relaxed);
        ON.store(true, Relaxed);
    }
}

/// Where the program itself begins in memory: what a call's address is
/// taken from to find it in the program's file.
fn base() -> usize {
    unsafe extern "C" fn first(info: *mut libc::dl_phdr_info, _size: libc::size_t, base: *mut libc::c_void) -> libc::c_int {
        // The program itself is the first told of.
        unsafe { *(base as *mut usize) = (*info).dlpi_addr as usize };
        1
    }
    let mut base = 0usize;
    unsafe { libc::dl_iterate_phdr(Some(first), &mut base as *mut usize as *mut libc::c_void) };
    base
}

/// The places whose remembered blocks hold the most, `most` of them, as
/// text: a line that says what is remembered and how much of what is live
/// that is, then a line for each place with its bytes, its blocks and its
/// calls from the allocation outward. A call is given as where it stands in
/// the program's file, which `addr2line` reads, and one outside the
/// program as nothing.
pub fn sites(most: usize) -> String {
    let from = SITES_FROM.load(Relaxed);
    if from == usize::MAX {
        return format!("no allocation is remembered: start the program with {SITES_VARIABLE}=<least bytes of one>\n");
    }
    let mut held: BTreeMap<u32, (u64, u64)> = BTreeMap::new();
    for blocks in &BLOCKS {
        for (bytes, place) in blocks.lock().unwrap_or_else(PoisonError::into_inner).values() {
            let of = held.entry(*place).or_default();
            *of = (of.0 + *bytes as u64, of.1 + 1);
        }
    }
    let calls: BTreeMap<u32, Vec<usize>> = PLACES.lock().unwrap_or_else(PoisonError::into_inner).values().map(|(place, calls)| (*place, calls.clone())).collect();
    let mut held: Vec<(u32, (u64, u64))> = held.into_iter().collect();
    held.sort_by(|a, b| b.1.cmp(&a.1));
    let (bytes, blocks) = held.iter().fold((0u64, 0u64), |all, (_, of)| (all.0 + of.0, all.1 + of.1));
    let base = base();
    let mut text = format!("remembered from {from} bytes: {bytes} bytes in {blocks} blocks from {} places, of {} bytes live\n", held.len(), live_bytes());
    for (place, (bytes, blocks)) in held.into_iter().take(most) {
        text.push_str(&format!("{bytes} {blocks}"));
        for call in calls.get(&place).into_iter().flatten() {
            // The address after the call: one less is within it.
            match call.checked_sub(base + 1) {
                Some(at) if base > 0 && at < 1 << 32 => text.push_str(&format!(" {at:x}")),
                _ => text.push_str(" -"),
            }
        }
        text.push('\n');
    }
    text
}

/// The bytes allocated and not freed since counting began; zero when
/// nothing is counted.
pub fn live_bytes() -> u64 {
    LIVE.iter().map(|lane| lane.0.load(Relaxed)).sum::<i64>().max(0) as u64
}

unsafe extern "C" {
    /// mimalloc's own account of the process (`mimalloc.h`).
    fn mi_process_info(
        elapsed_msecs: *mut usize,
        user_msecs: *mut usize,
        system_msecs: *mut usize,
        current_rss: *mut usize,
        peak_rss: *mut usize,
        current_commit: *mut usize,
        peak_commit: *mut usize,
        page_faults: *mut usize,
    );
}

/// What the allocator says it holds of the system's memory: on Linux
/// with what it has given back still counted (the module's words say
/// why).
pub fn committed_bytes() -> u64 {
    let (mut committed, mut unused) = (0usize, [0usize; 7]);
    let [a, b, c, d, e, f, g] = &mut unused;
    unsafe { mi_process_info(a, b, c, d, e, &mut committed, f, g) };
    committed as u64
}

unsafe extern "C" {
    /// The calling thread made known to the allocator, as its first
    /// allocation makes it: nothing more for a thread that is known
    /// (`mimalloc.h`).
    fn mi_thread_init();
    /// The calling thread's free pages back to where every thread can take
    /// them from, and with `force` what waits to go back to the system
    /// given back now (`mimalloc.h`). Nothing at all where the calling
    /// thread is not known to the allocator.
    fn mi_collect(force: bool);
    /// The allocator's counters as JSON, in a block of its own to be freed
    /// with `mi_free` (`mimalloc-stats.h`).
    fn mi_stats_get_json(buf_size: usize, buf: *mut libc::c_char) -> *mut libc::c_char;
    fn mi_free(block: *mut libc::c_void);
    /// One of the allocator's settings by its number, and that setting set
    /// (`mimalloc.h`): a number, read where it is used.
    fn mi_option_get(option: libc::c_int) -> libc::c_long;
    fn mi_option_set(option: libc::c_int, value: libc::c_long);
}

/// `mi_option_purge_delay` in `mimalloc.h`: how many milliseconds what is
/// free waits before it is given back, a second unless
/// `MIMALLOC_PURGE_DELAY` says otherwise.
const PURGE_DELAY: libc::c_int = 15;

/// The allocator's own counters, as it gives them: what it has reserved,
/// committed and given back, its pages and how many of them no thread owns.
pub fn allocator() -> String {
    let said = unsafe { mi_stats_get_json(0, std::ptr::null_mut()) };
    if said.is_null() {
        return "{}".to_string();
    }
    let text = unsafe { std::ffi::CStr::from_ptr(said) }.to_string_lossy().into_owned();
    unsafe { mi_free(said as *mut libc::c_void) };
    text
}

/// How much of what waits to go back to the system the allocator is asked
/// to give back ([`collect`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Give {
    /// What has waited its time, a second unless the allocator is told
    /// otherwise, and a few of its arenas at a call: what it hands back by
    /// itself when one of the program's threads next gives it the
    /// occasion. Nothing where nothing has come due, and that costs next
    /// to nothing to ask.
    Due,
    /// All of it, now: what was freed a moment ago as well, which is had
    /// from the system anew if it is taken again.
    All,
}

/// Held by the thread that has the allocator give back ([`collect`]), for
/// as long as it does.
static ONE: Mutex<()> = Mutex::new(());

/// Have the allocator let go of what the calling thread holds free, and
/// give back to the system what waits to be: all of it, or what has come
/// due ([`Give`]). Returns what it said it held before and after. For
/// finding out whose the memory is that is neither live nor given back:
/// the calling thread's, or every thread's. It is the one way the
/// allocator is asked to give back.
///
/// Whichever thread calls. One that has allocated nothing yet is not
/// known to the allocator, which then does nothing at all for it: so the
/// thread is made known first. That is a guard and mends nothing seen: a
/// thread just started in a runtime's pool for work that blocks, which
/// is where a reader past its mark calls from, was known to the
/// allocator each time it was tried, and the one caller seen to need it
/// is a test, whose own allocator is not this one. What is given back
/// is the calling thread's own free
/// pages and the room that was freed whole and has gone back to the
/// allocator's arenas, whichever thread freed it; what is free inside a
/// page another thread has in use stays with that thread. And the arenas
/// are gone through by one thread at a time: a call that comes while
/// another thread does so passes them over, and gives back nothing of
/// theirs.
///
/// So the allocator is asked here by one thread at a time ([`ONE`]): a
/// call that comes while another is under way waits for its end, and
/// neither passes the arenas over because of the other.
///
/// The allocator goes through its arenas unasked as well, and a call
/// that comes then passes them over as before: that meeting this does
/// not end. It goes through them on a thread that frees a page of memory
/// that has emptied or leaves one to the others, and now and then on one
/// that allocates, where something has come due; on a thread that ends,
/// whatever is due; and on one whose allocation found no room. Those are
/// any of the program's threads, the ones that answer nobody among them.
///
/// The two figures returned do not show what was given back where the
/// allocator gives back by telling the system that it does not need the
/// pages and goes on counting them as committed, as it does on Linux:
/// they are equal there. What the process holds resident shows it, and
/// the allocator's count of what it has given back ([`given_back_bytes`]).
pub fn collect(give: Give) -> (u64, u64) {
    #[cfg(test)]
    tests::came();
    let _one = ONE.lock().unwrap_or_else(PoisonError::into_inner);
    #[cfg(test)]
    let _within = tests::within();
    let before = committed_bytes();
    unsafe {
        mi_thread_init();
        mi_collect(give == Give::All);
    }
    (before, committed_bytes())
}

/// What `MIMALLOC_PURGE_DELAY` or the allocator itself says that what is
/// free waits, while [`give_back_at_once`] has it wait for nothing.
static WAITS: AtomicI64 = AtomicI64::new(-1);

/// Have the allocator give back what is freed at once, where it keeps it a
/// second otherwise; or as it was. A program that frees gigabytes a second,
/// as an ingest server does under load, holds in that second as much again
/// as what it uses: 1.4 GiB beside 2.7 on one of three tables. Giving back
/// at once costs it a tenth of its pace, for pages had anew, so it is for
/// while memory is short. What waits already is given back first. Nothing
/// where the allocator was told to give back at once, or never to.
///
/// By one caller at a time.
pub fn give_back_at_once(at_once: bool) {
    if at_once {
        let waits = unsafe { mi_option_get(PURGE_DELAY) } as i64;
        if waits <= 0 {
            return;
        }
        WAITS.store(waits, Relaxed);
        // Told to wait for nothing it looks no more at what waits: so that
        // is asked for before, and again for what came to it meanwhile.
        collect(Give::All);
        collect(Give::All);
        unsafe { mi_option_set(PURGE_DELAY, 0) };
    } else {
        let waits = WAITS.swap(-1, Relaxed);
        if waits > 0 {
            unsafe { mi_option_set(PURGE_DELAY, waits as libc::c_long) };
        }
    }
}

/// The bytes the allocator says it has given back to the system since the
/// program began (`purged` among its counters, [`allocator`]): 0 where it
/// does not say.
pub fn given_back_bytes() -> u64 {
    let said = allocator();
    said.split("\"purged\":").nth(1).and_then(|count| count.trim_start().split(|c: char| !c.is_ascii_digit()).next()?.parse().ok()).unwrap_or(0)
}

/// Whether allocations are counted: a program started to be looked into.
pub fn counting() -> bool {
    ON.load(Relaxed)
}

/// For a test elsewhere in the crate that asks whether the program was
/// started to be looked into, or has the allocator give back: the counting
/// as `counting` says, and the test alone among those that ask of the
/// allocator or read what it counts, for as long as what this gives is
/// held. Let go of, however the test ends, it leaves the counting as it
/// found it.
#[cfg(test)]
pub(crate) fn alone_with_counting(counting: bool) -> impl Drop {
    tests::alone_with_counting(counting)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering::SeqCst;
    use std::time::{Duration, Instant};

    use super::*;

    /// The tests here ask of one allocator, which is the whole program's:
    /// their bodies run one at a time, so that neither allocates, frees
    /// or has the allocator give back while the other reads what it
    /// holds or has given back. The hold ends as a test returns. That
    /// test's own thread ends after it, and what the allocator does for
    /// a thread that ends is not within the hold: it lets the thread's
    /// pages go, and goes through its arenas whatever is due, so that an
    /// asking for all that comes in that moment passes them over and
    /// gives back nothing. A test that goes by what an asking gave back
    /// therefore asks again ([`all_since`], [`nothing_waits`]).
    ///
    /// Every test of this crate that calls [`collect`], or goes through
    /// something that calls it, must hold this for the whole of the call:
    /// the counts below are the program's, and a call from elsewhere is
    /// counted with a test's own. One elsewhere in the crate holds it by
    /// [`alone_with_counting`], as the test that asks a server's
    /// `/heap/collect` through its door does.
    static ALONE: Mutex<()> = Mutex::new(());

    /// The tests' hold with the counting set for it: put back as it was
    /// found when this is dropped, a test's panic included, and before
    /// the hold ends.
    pub(super) struct Counting {
        found: bool,
        _alone: std::sync::MutexGuard<'static, ()>,
    }

    pub(super) fn alone_with_counting(counting: bool) -> Counting {
        let _alone = ALONE.lock().unwrap_or_else(PoisonError::into_inner);
        Counting { found: ON.swap(counting, Relaxed), _alone }
    }

    impl Drop for Counting {
        fn drop(&mut self) {
            ON.store(self.found, Relaxed);
        }
    }

    /// The calls of [`collect`] that have come to ask, those that have
    /// got to ask, those the allocator is being asked by, and the most of
    /// those there were at once.
    static CAME: AtomicUsize = AtomicUsize::new(0);
    static ENTERED: AtomicUsize = AtomicUsize::new(0);
    static WITHIN: AtomicUsize = AtomicUsize::new(0);
    static MOST: AtomicUsize = AtomicUsize::new(0);
    /// Held by a test for as long as a call that asks the allocator is to
    /// stay where it is.
    static HOLD: Mutex<()> = Mutex::new(());

    pub(super) fn came() {
        CAME.fetch_add(1, SeqCst);
    }

    /// A call that asks the allocator, from when it may until it has.
    pub(super) struct Within;

    pub(super) fn within() -> Within {
        ENTERED.fetch_add(1, SeqCst);
        MOST.fetch_max(WITHIN.fetch_add(1, SeqCst) + 1, SeqCst);
        drop(HOLD.lock().unwrap_or_else(PoisonError::into_inner));
        Within
    }

    impl Drop for Within {
        fn drop(&mut self) {
            WITHIN.fetch_sub(1, SeqCst);
        }
    }

    /// Until `so` is, and no longer than anything here takes on a machine
    /// that does it at all.
    fn until(what: &str, so: impl Fn() -> bool) {
        let waited = Instant::now();
        while !so() {
            assert!(waited.elapsed() < Duration::from_secs(60), "{what}");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// Ask for all that waits (`ask`) until the allocator says it has
    /// given back `least` bytes more than `before`, three times at the
    /// most: what it has given back since. An asking that comes while a
    /// thread ends passes the arenas over ([`ALONE`]); the one after it
    /// does not, and an asking that does nothing gives back nothing
    /// however often it is made.
    fn all_since(before: u64, least: u64, ask: impl Fn()) -> u64 {
        let mut given = 0;
        for _ in 0..3 {
            ask();
            given = given_back_bytes().saturating_sub(before);
            if given >= least {
                break;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        given
    }

    /// Nothing waits in the allocator from before: asked for all twice,
    /// a millisecond apart, since the first may come while the thread of
    /// the test before ends ([`ALONE`]).
    fn nothing_waits() {
        collect(Give::All);
        std::thread::sleep(Duration::from_millis(1));
        collect(Give::All);
    }

    /// What the allocator says it has given back, read into a buffer of
    /// the caller's own. [`given_back_bytes`] has the allocator make a
    /// block and frees it, and a thread that frees gives the allocator
    /// its occasion: where a test asks what an asking did to what was
    /// due, the reading must not be an occasion of its own.
    fn given_back_quietly() -> u64 {
        let mut said = vec![0u8; 1 << 18];
        let made = unsafe { mi_stats_get_json(said.len(), said.as_mut_ptr() as *mut libc::c_char) };
        assert!(!made.is_null(), "the allocator did not say what it holds");
        let said = String::from_utf8_lossy(&said);
        let count = said.split("\"purged\":").nth(1).unwrap_or_else(|| panic!("no count of what was given back in what the allocator said"));
        count.trim_start().split(|c: char| !c.is_ascii_digit()).next().and_then(|count| count.parse().ok()).expect("a count of what was given back")
    }

    /// 256 MiB taken from the allocator by hand, written, and freed
    /// whole by this thread: the allocator's for a second yet, before it
    /// gives them back by itself.
    fn freed_whole() {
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
        for block in blocks {
            unsafe { from_system.dealloc(block as *mut u8, layout) };
        }
    }

    #[test]
    fn what_is_allocated_and_not_freed_is_counted_while_counting_is_on() {
        let _alone = ALONE.lock().unwrap_or_else(PoisonError::into_inner);
        // The tests' own allocator is the system's: the counting is tried
        // on blocks asked of this one by hand.
        let counted = Counted::new();
        let layout = Layout::from_size_align(1 << 20, 8).unwrap();
        let before = live_bytes();
        let quiet = unsafe { counted.alloc(layout) };
        assert_eq!(live_bytes(), before);
        ON.store(true, Relaxed);
        let block = unsafe { counted.alloc(layout) };
        assert_eq!(live_bytes(), before + (1 << 20));
        let block = unsafe { counted.realloc(block, layout, 3 << 20) };
        assert_eq!(live_bytes(), before + (3 << 20));
        let zeroed = unsafe { counted.alloc_zeroed(layout) };
        assert_eq!((live_bytes(), unsafe { *zeroed }), (before + (4 << 20), 0));
        // Freed by another thread than the one that allocated it.
        let (block, zeroed) = (block as usize, zeroed as usize);
        std::thread::spawn(move || {
            let counted = Counted::new();
            unsafe { counted.dealloc(block as *mut u8, Layout::from_size_align(3 << 20, 8).unwrap()) };
            unsafe { counted.dealloc(zeroed as *mut u8, Layout::from_size_align(1 << 20, 8).unwrap()) };
        })
        .join()
        .unwrap();
        assert_eq!(live_bytes(), before);
        ON.store(false, Relaxed);
        unsafe { counted.dealloc(quiet, layout) };
        assert_eq!(live_bytes(), before);
        // The allocator holds at least what was just asked of it.
        let held = unsafe { counted.alloc(layout) };
        assert!(committed_bytes() >= 1 << 20, "{}", committed_bytes());
        unsafe { counted.dealloc(held, layout) };

        // Large blocks remembered with where they were made, until freed.
        assert!(sites(8).starts_with("no allocation is remembered"));
        ON.store(true, Relaxed);
        SITES_FROM.store(1 << 16, Relaxed);
        let small = Layout::from_size_align(1 << 10, 8).unwrap();
        let (a, b, c) = unsafe { (counted.alloc(layout), counted.alloc_zeroed(layout), counted.alloc(small)) };
        let said = sites(8);
        let first: Vec<&str> = said.lines().next().unwrap().split(' ').collect();
        assert_eq!((first[4], first[7]), ("2097152", "2"), "{said}");
        // Each of the two has a place of its own, with calls to find it by.
        assert_eq!(said.lines().count(), 3, "{said}");
        assert!(said.lines().skip(1).all(|line| line.starts_with("1048576 1 ") && line.split(' ').count() > 4), "{said}");
        // Grown, it is remembered at its new size; freed, forgotten.
        let a = unsafe { counted.realloc(a, layout, 2 << 20) };
        assert!(sites(8).lines().nth(1).unwrap().starts_with("2097152 1 "), "{}", sites(8));
        unsafe { counted.dealloc(a, Layout::from_size_align(2 << 20, 8).unwrap()) };
        unsafe { counted.dealloc(b, layout) };
        unsafe { counted.dealloc(c, small) };
        assert!(sites(8).lines().next().unwrap().contains(": 0 bytes in 0 blocks"), "{}", sites(8));
        SITES_FROM.store(usize::MAX, Relaxed);
        ON.store(false, Relaxed);
    }

    #[test]
    fn what_is_freed_is_given_back_at_once_while_it_is_to_be() {
        let _alone = ALONE.lock().unwrap_or_else(PoisonError::into_inner);
        nothing_waits();
        assert_eq!(unsafe { mi_option_get(PURGE_DELAY) }, 1000, "the number of the setting is another's, or MIMALLOC_PURGE_DELAY is set");
        const LEAST: u64 = 200 << 20;
        // As it is, what is freed waits.
        let before = given_back_quietly();
        freed_whole();
        let waits = given_back_quietly() - before;
        assert!(waits < LEAST, "{waits} bytes were given back as they were freed");
        // Told to, it gives that back, and from then on all as it is freed.
        give_back_at_once(true);
        let before_more = given_back_quietly();
        assert!(before_more - before >= LEAST, "{} bytes were given back of those that waited", before_more - before);
        freed_whole();
        let at_once = given_back_quietly() - before_more;
        assert!(at_once >= LEAST, "{at_once} bytes were given back as they were freed");
        // And then as it was.
        give_back_at_once(false);
        assert_eq!(unsafe { mi_option_get(PURGE_DELAY) }, 1000);
        // One told to by its environment is left as it is.
        unsafe { mi_option_set(PURGE_DELAY, 0) };
        give_back_at_once(true);
        give_back_at_once(false);
        assert_eq!(unsafe { mi_option_get(PURGE_DELAY) }, 0);
        unsafe { mi_option_set(PURGE_DELAY, 1000) };
    }

    #[test]
    fn a_thread_that_has_allocated_nothing_has_the_allocator_give_back_what_another_freed() {
        let _alone = ALONE.lock().unwrap_or_else(PoisonError::into_inner);
        // The tests' own allocator is the system's: nothing is asked of
        // this one but by hand, so a thread started here is one it does
        // not know. (Not through `Counted`: the test beside this one
        // counts what is asked of that.)
        let from_system = mimalloc::MiMalloc;
        let layout = Layout::from_size_align(1 << 20, 8).unwrap();
        // What the allocator says it has given back, not what it counts
        // as committed, which does not fall when it gives back: see
        // [`collect`].
        assert!(allocator().contains("\"purged\":"), "no count of what was given back in {}", allocator());
        let given_back = given_back_bytes;
        // 256 MiB taken, written and freed whole by this thread: the
        // allocator's for a second yet, before it gives them back itself.
        let blocks: Vec<usize> = (0..256)
            .map(|_| unsafe {
                let block = from_system.alloc(layout);
                assert!(!block.is_null());
                std::ptr::write_bytes(block, 1, 1 << 20);
                block as usize
            })
            .collect();
        let before = given_back();
        for block in blocks {
            unsafe { from_system.dealloc(block as *mut u8, layout) };
        }
        // Each time by a thread as new, which the allocator does not know.
        let given = all_since(before, 128 << 20, || {
            std::thread::spawn(|| collect(Give::All)).join().unwrap();
        });
        assert!(given >= 128 << 20, "asked by a thread it did not know, the allocator gave back {given} bytes of 256 MiB freed");
    }

    /// The allocator is asked by one thread at a time: one that comes to
    /// ask while another does waits for it. A program's own thread that
    /// gives the allocator its occasion and one that asks for all that
    /// waits would otherwise meet in the allocator, which lets the later
    /// of two pass its arenas over.
    ///
    /// The first is held where it asks until the second has come to ask.
    /// Without the wait the second goes on to ask beside it; with it the
    /// second is seen not to, and to ask when the first has: both have
    /// got to ask at the end, so one that came, found the first asking
    /// and went away without asking fails here as one that asked beside
    /// it does. What is not held: a second thread kept from its
    /// processor, between coming and asking, for as long as the first
    /// takes to leave would pass here without the wait.
    ///
    /// The counts are the program's, so no other test may call
    /// [`collect`] meanwhile: each holds [`ALONE`], one elsewhere in the
    /// crate by [`alone_with_counting`].
    #[test]
    fn a_thread_that_comes_to_ask_the_allocator_waits_for_the_one_that_is_asking() {
        let _alone = ALONE.lock().unwrap_or_else(PoisonError::into_inner);
        let hold = HOLD.lock().unwrap_or_else(PoisonError::into_inner);
        let (came, entered) = (CAME.load(SeqCst), ENTERED.load(SeqCst));
        let first = std::thread::spawn(|| collect(Give::Due));
        until("the first did not come to ask the allocator", || WITHIN.load(SeqCst) == 1);
        let second = std::thread::spawn(|| collect(Give::All));
        until("the second did not come to ask the allocator", || CAME.load(SeqCst) >= came + 2);
        drop(hold);
        first.join().unwrap();
        second.join().unwrap();
        assert_eq!(MOST.load(SeqCst), 1, "two threads asked the allocator at once");
        assert_eq!(ENTERED.load(SeqCst) - entered, 2, "a thread that came to ask the allocator while another asked did not ask it afterwards");
    }

    /// Asked for what has come due, the allocator keeps what was freed
    /// this moment; asked for all, it gives that back. So a thread that
    /// gives the allocator its occasion with [`Give::Due`] hands back
    /// nothing before its time.
    ///
    /// What waits in an arena comes due a second after the FIRST of it
    /// was freed there, and what is freed there later does not move that.
    /// So a round begins with nothing waiting, and its time is counted
    /// from before that, not from its own freeing: whatever came to wait
    /// in the round, from this thread or from one that ended beside it,
    /// is no older than the round. A machine with much else to do may
    /// take long over a round: one that took half a second or more says
    /// nothing of what is due and is made again, and where none of eight
    /// was quick enough the test has shown only that all is given back
    /// when all is asked for.
    #[test]
    fn asked_for_what_is_due_the_allocator_keeps_what_was_freed_this_moment() {
        let _alone = ALONE.lock().unwrap_or_else(PoisonError::into_inner);
        for _ in 0..8 {
            let began = Instant::now();
            nothing_waits();
            let before = given_back_bytes();
            freed_whole();
            collect(Give::Due);
            let (due, took) = (given_back_bytes() - before, began.elapsed());
            let all = all_since(before, 128 << 20, || {
                collect(Give::All);
            });
            assert!(all >= 128 << 20, "asked for all, the allocator gave back {all} bytes of 256 MiB freed");
            if took < Duration::from_millis(500) {
                assert!(due < 128 << 20, "asked for what had come due in a round of {took:?} that began with nothing waiting, the allocator gave back {due} bytes of the 256 MiB freed in it");
                return;
            }
        }
        eprintln!("no round of eight was quick enough to say what the allocator keeps when it is asked for what is due");
    }

    /// And what has come due it gives back when it is asked for what is
    /// due: a thread that gives the allocator its occasion with
    /// [`Give::Due`] does not ask for nothing. 256 MiB freed, with
    /// nothing waiting before them, and a second and a fifth waited with
    /// nothing asked of the allocator; then asked as that thread asks, a
    /// few times, since one call goes through a few of the arenas.
    ///
    /// What was given back is read without the allocator being asked for
    /// a block ([`given_back_quietly`]), and from before the freeing: so
    /// what is counted was given back by the freeing or by the asking,
    /// and the freeing gives nothing back where nothing waited.
    #[test]
    fn asked_for_what_is_due_the_allocator_gives_back_what_has_come_due() {
        let _alone = ALONE.lock().unwrap_or_else(PoisonError::into_inner);
        nothing_waits();
        let before = given_back_quietly();
        freed_whole();
        let kept = given_back_quietly() - before;
        std::thread::sleep(Duration::from_millis(1200));
        let mut due = 0;
        for _ in 0..8 {
            collect(Give::Due);
            due = given_back_quietly() - before;
            if due >= 128 << 20 {
                break;
            }
        }
        assert!(due >= 128 << 20, "asked for what was due more than a second after 256 MiB were freed, the allocator had given back {due} bytes ({kept} of them as they were freed)");
    }
}
