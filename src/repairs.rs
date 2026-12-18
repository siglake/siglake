//! What a decoder mends in a record that it does not refuse, counted.
//!
//! A request's framing is checked down to each record before it is
//! acknowledged ([`crate::otlp::count_log_records`]); what is inside a
//! record is read afterwards, and a record with something malformed in it
//! is still a row. Three things are mended on the way, and each is counted
//! here where it happens, on the decoding thread, and collected by whoever
//! called the decoder ([`take`]): the counting costs a record that needs no
//! mending nothing.

use std::cell::Cell;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

/// What was mended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Repair {
    /// Text that is not UTF-8: its bad bytes are replaced (U+FFFD).
    Text = 0,
    /// A field cut short, or otherwise not protobuf: the message it is in
    /// ends there, with what was read of it before.
    Cut = 1,
    /// A trace or span id that is there and is not of its length: kept as
    /// no value.
    Id = 2,
}

thread_local! {
    static MENDED: Cell<[u64; 3]> = const { Cell::new([0; 3]) };
}

/// Count one mending on this thread.
#[cold]
#[inline(never)]
pub fn note(repair: Repair) {
    MENDED.with(|mended| {
        let mut counts = mended.get();
        counts[repair as usize] += 1;
        mended.set(counts);
    });
}

/// What this thread has mended since it was last asked, by [`Repair`]:
/// texts, cuts, ids.
pub fn take() -> [u64; 3] {
    MENDED.with(|mended| mended.replace([0; 3]))
}

/// What has been mended in the records of one table since the server
/// started, added to by whichever thread decoded them: a server of several
/// tables says of each what it says of itself, so that whoever sends the
/// malformed records can be found by the table they send to.
#[derive(Debug, Default)]
pub struct Mended {
    pub text: AtomicU64,
    pub cut: AtomicU64,
    pub ids: AtomicU64,
}

impl Mended {
    /// Add what a thread has mended, as [`take`] gives it.
    pub fn add(&self, mended: [u64; 3]) {
        self.text.fetch_add(mended[0], Relaxed);
        self.cut.fetch_add(mended[1], Relaxed);
        self.ids.fetch_add(mended[2], Relaxed);
    }
}
