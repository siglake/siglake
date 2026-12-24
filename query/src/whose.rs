//! Which question the memory in use was taken for.
//!
//! What the steps of a question's plan count is what they say of
//! themselves ([`crate::held::Own`]), and a step that says nothing counts
//! nothing: four of DataFusion's were found that hold gigabytes so. What is
//! told here is told by the allocator. The reader's program is started with
//! [`Apart`], which has the writer's allocator do the work and counts each
//! block to the question whose work the thread is at when it asks for it.
//!
//! A thread is at a question's work while it polls the task that answers it
//! ([`Scope`]) or one that DataFusion began for it ([`Tracer`]). A block of
//! [`LARGE`] bytes or more is marked as that question's, by its address, and
//! is taken off the same question's count whoever frees it, on whichever
//! thread and however late. A smaller one is taken off the count of the
//! question at whose work it is freed, which is nearly always the same.
//!
//! So a count is wrong by this much, and is used for nothing but to tell
//! which question holds the most ([`crate::given_up`]):
//!
//! - what a thread at no question's work takes is nobody's: what the store
//!   sends, which the scans' room counts;
//! - what the reader keeps of what a question read, a file's footer or its
//!   index, is that question's while it lasts, and nobody's after;
//! - each thread keeps up to [`UNSAID`] bytes to itself until it leaves the
//!   question's work;
//! - of a question that is over nothing more is counted.
//!
//! What it costs, where the thread is at a question's work: some
//! instructions an allocation, on the thread's own memory. Elsewhere it is
//! one comparison, and nothing at all in a program that is not started with
//! [`Apart`], as the writer's is not.

use std::alloc::{GlobalAlloc, Layout};
use std::any::Any;
use std::cell::{Cell, RefCell};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicI64, AtomicPtr, AtomicU32, Ordering::Relaxed};
use std::sync::Arc;
use std::task::{Context, Poll};

use datafusion::common::runtime::JoinSetTracer;
use futures::future::BoxFuture;

use crate::given_up::Question;

/// The least bytes of a block that is marked: blocks of this size begin at
/// least this far apart, so that each has a mark of its own.
const LARGE: usize = 1 << LARGE_BITS;
const LARGE_BITS: u32 = 14;

/// What a thread counts before it says so.
const UNSAID: i64 = 256 << 10;

/// The questions that can be told apart at one time. One that finds no
/// place is not counted here.
const PLACES: usize = 1 << PLACE_BITS;
const PLACE_BITS: u32 = 10;

/// A question's place: its number while it is under way, 0 while the place is
/// free, and what it holds. The number's low bits are the place, and no
/// other question's number is the same for four million more: so what is
/// freed after its question is over is not taken off another's count.
#[repr(align(64))]
struct Place {
    whose: AtomicU32,
    bytes: AtomicI64,
}

static HELD: [Place; PLACES] = [const { Place { whose: AtomicU32::new(0), bytes: AtomicI64::new(0) } }; PLACES];
static NEXT: AtomicU32 = AtomicU32::new(1);

/// A place among [`HELD`], given back when it is let go of. 0 where there
/// was none.
#[derive(Debug)]
pub(crate) struct Number(u32);

impl Number {
    pub(crate) fn new() -> Number {
        let first = NEXT.fetch_add(1, Relaxed);
        for n in 0..PLACES as u32 {
            // The first place is nobody's.
            let place = (first.wrapping_add(n)) & (PLACES as u32 - 1);
            let number = (first << PLACE_BITS) | place;
            let of = &HELD[place as usize];
            if place != 0 && of.whose.compare_exchange(0, number, Relaxed, Relaxed).is_ok() {
                of.bytes.store(0, Relaxed);
                return Number(number);
            }
        }
        Number(0)
    }

    /// Of a question that is not told apart.
    pub(crate) fn none() -> Number {
        Number(0)
    }

    /// The bytes it holds.
    pub(crate) fn bytes(&self) -> u64 {
        match self.0 {
            0 => 0,
            number => HELD[number as usize & (PLACES - 1)].bytes.load(Relaxed).max(0) as u64,
        }
    }
}

impl Drop for Number {
    fn drop(&mut self) {
        if self.0 != 0 {
            HELD[self.0 as usize & (PLACES - 1)].whose.store(0, Relaxed);
        }
    }
}

#[inline]
fn count(whose: u32, bytes: i64) {
    let of = &HELD[whose as usize & (PLACES - 1)];
    if whose != 0 && of.whose.load(Relaxed) == whose {
        of.bytes.fetch_add(bytes, Relaxed);
    }
}

/// What this thread is at: the number of the question, 0 of none, and what it
/// has taken and not said. Nothing to initialise and nothing to drop, so it
/// may be read from within the allocator.
struct Here {
    whose: Cell<u32>,
    unsaid: Cell<i64>,
}

thread_local! {
    static HERE: Here = const { Here { whose: Cell::new(0), unsaid: Cell::new(0) } };
    /// The question itself, for what is begun from this thread. Not read by
    /// the allocator.
    static QUESTION: RefCell<Option<Arc<Question>>> = const { RefCell::new(None) };
}

impl Here {
    #[inline]
    fn takes(&self, bytes: i64) {
        let unsaid = self.unsaid.get() + bytes;
        if unsaid.abs() < UNSAID {
            self.unsaid.set(unsaid);
        } else {
            self.unsaid.set(0);
            count(self.whose.get(), unsaid);
        }
    }

    /// Go over to the work of `whose`: which it was at before.
    fn at(&self, whose: u32) -> u32 {
        count(self.whose.get(), self.unsaid.replace(0));
        self.whose.replace(whose)
    }
}

/// The marks of the large blocks, by address: of each gibibyte of addresses a
/// table, made when a block in it is first marked and kept. That is a word
/// for each 16 KiB, of which only the pages that hold one are ever touched.
const TABLE_BITS: u32 = 16;
/// Addresses are of 48 bits. A block above is nobody's.
const TABLES: usize = 1 << (48 - LARGE_BITS - TABLE_BITS);
type Table = [AtomicU32; 1 << TABLE_BITS];
static MARKS: [AtomicPtr<Table>; TABLES] = [const { AtomicPtr::new(std::ptr::null_mut()) }; TABLES];

/// Where the mark of `block` is, in a table that is `made` if there is none.
#[inline]
fn mark_of(block: *mut u8, made: bool) -> Option<&'static AtomicU32> {
    let at = block as usize >> LARGE_BITS;
    let table = MARKS.get(at >> TABLE_BITS)?;
    let mut marks = table.load(std::sync::atomic::Ordering::Acquire);
    if marks.is_null() {
        if !made {
            return None;
        }
        marks = table_for(table)?;
    }
    // SAFETY: a table is made whole and zeroed, never moved and never freed.
    Some(unsafe { &(*marks)[at & ((1 << TABLE_BITS) - 1)] })
}

/// Not from the allocator this is called by, but from the system's.
#[cold]
fn table_for(table: &AtomicPtr<Table>) -> Option<*mut Table> {
    use std::sync::atomic::Ordering::{AcqRel, Acquire};
    let layout = Layout::new::<Table>();
    // SAFETY: the layout is of more than no bytes, and zeroes are a table.
    let new = unsafe { std::alloc::System.alloc_zeroed(layout) } as *mut Table;
    if new.is_null() {
        return None;
    }
    match table.compare_exchange(std::ptr::null_mut(), new, AcqRel, Acquire) {
        Ok(_) => Some(new),
        Err(others) => {
            // SAFETY: made above, and given to no one.
            unsafe { std::alloc::System.dealloc(new as *mut u8, layout) };
            Some(others)
        }
    }
}

/// `block` was given to this thread.
#[inline]
fn taken(block: *mut u8, bytes: usize) {
    let _ = HERE.try_with(|here| {
        let whose = here.whose.get();
        if whose == 0 || block.is_null() {
            return;
        }
        if bytes >= LARGE {
            let Some(mark) = mark_of(block, true) else { return };
            mark.store(whose, Relaxed);
        }
        here.takes(bytes as i64);
    });
}

/// `block` is about to be freed: before it is, so that whoever is given its
/// address next does not lose the mark. Whose it was, where it had one.
#[inline]
fn freed(block: *mut u8, bytes: usize) -> u32 {
    let whose = match bytes >= LARGE {
        true => mark_of(block, false).map_or(0, |mark| mark.swap(0, Relaxed)),
        false => 0,
    };
    let _ = HERE.try_with(|here| {
        let at = here.whose.get();
        if at != 0 && (whose == at || bytes < LARGE) {
            here.takes(-(bytes as i64));
        } else if whose != 0 {
            count(whose, -(bytes as i64));
        }
    });
    whose
}

/// An allocator that has `A` do the work, and counts what is taken to the
/// question it is taken for: see the module.
pub struct Apart<A>(pub A);

// SAFETY: every call is passed on to `A` as it came, and what `A` says is
// returned.
unsafe impl<A: GlobalAlloc> GlobalAlloc for Apart<A> {
    #[inline]
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let block = unsafe { self.0.alloc(layout) };
        taken(block, layout.size());
        block
    }

    #[inline]
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let block = unsafe { self.0.alloc_zeroed(layout) };
        taken(block, layout.size());
        block
    }

    #[inline]
    unsafe fn dealloc(&self, block: *mut u8, layout: Layout) {
        freed(block, layout.size());
        unsafe { self.0.dealloc(block, layout) }
    }

    #[inline]
    unsafe fn realloc(&self, block: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let whose = freed(block, layout.size());
        let moved = unsafe { self.0.realloc(block, layout, new_size) };
        if !moved.is_null() {
            taken(moved, new_size);
        } else if whose != 0 {
            // It is where it was, and whose it was.
            if let Some(mark) = mark_of(block, true) {
                mark.store(whose, Relaxed);
                count(whose, layout.size() as i64);
            }
        }
        moved
    }
}

/// This thread at the work of one question, or of none, until it is let go
/// of.
struct At {
    number: u32,
    question: Option<Arc<Question>>,
    /// Of this thread.
    _here: std::marker::PhantomData<*const ()>,
}

fn at(question: Option<Arc<Question>>) -> At {
    let number = question.as_ref().map_or(0, |question| question.number().0);
    let question = QUESTION.with(|here| here.replace(question));
    At { number: HERE.with(|here| here.at(number)), question, _here: std::marker::PhantomData }
}

impl Drop for At {
    fn drop(&mut self) {
        HERE.with(|here| here.at(self.number));
        let _ = QUESTION.try_with(|here| here.replace(self.question.take()));
    }
}

/// The question whose work this thread is at.
pub(crate) fn here() -> Option<Arc<Question>> {
    QUESTION.try_with(|here| here.borrow().clone()).ok().flatten()
}

/// Whether the question whose work this thread is at was given up.
pub(crate) fn is_over() -> bool {
    QUESTION.try_with(|here| here.borrow().as_ref().is_some_and(|question| question.is_over())).unwrap_or(false)
}

/// Work done for one question, or for none: whichever thread polls it is at
/// that question's work meanwhile.
///
/// Work of a question that was given up goes no further: what it holds is
/// let go of where it is next polled, and it never ends. Whoever waits for
/// it is told by the question itself ([`Question::or_over`]).
pub(crate) struct Scope<F> {
    of: Option<Arc<Question>>,
    work: Option<F>,
}

impl<F> Drop for Scope<F> {
    fn drop(&mut self) {
        if self.work.is_some() {
            let _at = at(self.of.take());
            self.work = None;
        }
    }
}

impl<F: Future + Unpin> Future for Scope<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        let this = &mut *self;
        let _at = at(this.of.clone());
        if this.of.as_ref().is_some_and(|question| question.is_over()) {
            this.work = None;
        }
        match &mut this.work {
            Some(work) => Pin::new(work).poll(cx),
            None => Poll::Pending,
        }
    }
}

/// `work`, done for `question`.
pub(crate) fn done_for<'a, T: 'a>(question: Arc<Question>, work: impl Future<Output = T> + Send + 'a) -> Scope<BoxFuture<'a, T>> {
    Scope { of: Some(question), work: Some(Box::pin(work)) }
}

/// `work`, done for the question whose work this thread is at, if any, on
/// whichever thread it is polled.
pub(crate) fn done_for_this<'a, T: 'a>(work: impl Future<Output = T> + Send + 'a) -> Scope<BoxFuture<'a, T>> {
    Scope { of: here(), work: Some(Box::pin(work)) }
}

/// Has every task that DataFusion begins be at the work of the question it
/// was begun for.
pub(crate) struct Tracer;

impl JoinSetTracer for Tracer {
    fn trace_future(&self, work: BoxFuture<'static, Box<dyn Any + Send>>) -> BoxFuture<'static, Box<dyn Any + Send>> {
        match here() {
            Some(question) => Box::pin(Scope { of: Some(question), work: Some(work) }),
            None => work,
        }
    }

    fn trace_block(&self, work: Box<dyn FnOnce() -> Box<dyn Any + Send> + Send>) -> Box<dyn FnOnce() -> Box<dyn Any + Send> + Send> {
        match here() {
            Some(question) => Box::new(move || {
                let _at = at(Some(question));
                work()
            }),
            None => work,
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::given_up::Watch;

    const MIB: u64 = 1 << 20;

    /// So many bytes taken as `question`'s work, and touched by nobody.
    pub(crate) fn taken_for(question: &Arc<Question>, bytes: u64) -> Vec<u8> {
        let _at = at(Some(question.clone()));
        Vec::with_capacity(bytes as usize)
    }

    fn watch() -> Arc<Watch> {
        Watch::new(u64::MAX, std::time::Duration::ZERO, || 0, |_| ())
    }

    #[test]
    fn what_is_taken_at_a_questions_work_is_counted_to_it_until_it_is_freed_wherever_that_is() {
        let watch = watch();
        let (one, other) = (watch.begin(), watch.begin());
        let held = || [&one, &other].map(|question| question.number().bytes());
        let _nobodys: Vec<u8> = Vec::with_capacity(30 << 20);
        assert_eq!(held(), [0, 0]);
        let of_one = taken_for(&one, 30 * MIB);
        let mut of_other = taken_for(&other, 5 * MIB);
        assert_eq!(held(), [30 * MIB, 5 * MIB]);
        // Grown at another's work: it is taken anew, by whoever has it grow.
        {
            let _at = at(Some(one.clone()));
            of_other.reserve_exact(7 << 20);
        }
        assert_eq!(held(), [37 * MIB, 0]);
        // Freed on another thread, at nobody's work or at another question's.
        std::thread::spawn(move || drop(of_one)).join().unwrap();
        {
            let _at = at(Some(other.clone()));
            drop(of_other);
        }
        assert_eq!(held(), [0, 0]);
        // Small blocks: to less than what a thread keeps to itself.
        let small: Vec<Vec<u8>> = {
            let _at = at(Some(one.clone()));
            (0..100_000).map(|_| Vec::with_capacity(100)).collect()
        };
        let list = (small.capacity() * size_of::<Vec<u8>>()) as u64;
        assert!(held()[0].abs_diff(list + 10_000_000) < 64 << 10 && held()[1] == 0, "{:?} and {list}", held());
        // What is freed once its question is over is taken off no other's count.
        let late = taken_for(&one, 9 * MIB);
        let place = one.number().0 as usize & (PLACES - 1);
        drop(one);
        assert_eq!(HELD[place].whose.load(Relaxed), 0);
        HELD[place].whose.store(77 << PLACE_BITS | place as u32, Relaxed);
        HELD[place].bytes.store(5, Relaxed);
        drop(late);
        assert_eq!(HELD[place].bytes.load(Relaxed), 5);
        HELD[place].whose.store(0, Relaxed);
    }

    /// What a task and a thread that DataFusion begins take is of the
    /// question at whose work they were begun, and so is what those begin; and
    /// they go no further once it is given up.
    #[tokio::test(flavor = "multi_thread")]
    async fn what_datafusion_begins_for_a_question_is_at_its_work() {
        use datafusion::common::runtime::JoinSet;
        let watch = watch();
        let question = watch.begin();
        let begun = done_for(question.clone(), async {
            let mut tasks = JoinSet::new();
            tasks.spawn(async {
                let mut within = JoinSet::new();
                within.spawn_blocking(|| Vec::<u8>::with_capacity(20 << 20));
                let block = within.join_next().await.unwrap().unwrap();
                (block, Vec::<u8>::with_capacity(10 << 20))
            });
            tasks.join_next().await.unwrap().unwrap()
        });
        let blocks = begun.await;
        // With what the tasks themselves take.
        assert!(question.number().bytes().abs_diff(30 * MIB) < 64 << 10);
        drop(blocks);
        assert!(question.number().bytes() < 64 << 10);
        assert!(here().is_none());

        let mut tasks = JoinSet::new();
        let (tell, mut told) = tokio::sync::mpsc::channel::<()>(1);
        {
            let _at = at(Some(question.clone()));
            tasks.spawn(async move {
                let _tell = tell;
                loop {
                    tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                }
            });
        }
        question.give_up(1, String::new());
        // What the task held is let go of, and the task never ends as if it were done.
        assert_eq!(told.recv().await, None);
        assert!(tokio::time::timeout(std::time::Duration::from_millis(20), tasks.join_next()).await.is_err());
    }
}
