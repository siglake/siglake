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

/// What was mended in requests whose sender has not been told of it yet.
///
/// A request is acknowledged before it is decoded, so what is mended in it
/// cannot be said in its own answer. It is added here by the thread that
/// decodes it, and taken by the thread that answers the next request the
/// same sender sends for the same table, which says it there, in OTLP's
/// partial success ([`said`]). A sender that sends nothing more is not
/// told: the table's counters ([`Mended`]) hold it either way.
#[derive(Debug, Default)]
pub struct Untold {
    requests: AtomicU64,
    mended: Mended,
}

impl Untold {
    /// Add what was mended in one request.
    pub fn add(&self, mended: [u64; 3]) {
        self.mended.add(mended);
        self.requests.fetch_add(1, Relaxed);
    }

    /// What there is to tell, which is told once: how many requests, and
    /// what was mended in them. `None`: nothing, which costs one look.
    pub fn take(&self) -> Option<(u64, [u64; 3])> {
        if self.requests.load(Relaxed) == 0 {
            return None;
        }
        let requests = self.requests.swap(0, Relaxed);
        let mended = [self.mended.text.swap(0, Relaxed), self.mended.cut.swap(0, Relaxed), self.mended.ids.swap(0, Relaxed)];
        (requests > 0 && mended != [0; 3]).then_some((requests, mended))
    }
}

/// What a sender is told of what was mended in its earlier requests: the
/// message of a partial success that rejects nothing.
pub fn said(requests: u64, mended: [u64; 3]) -> String {
    let counted = |n: u64, one: &str, many: &str| (n > 0).then(|| format!("{n} {}", if n == 1 { one } else { many }));
    let what: Vec<String> = [
        counted(mended[0], "text that was not UTF-8 (its bad bytes replaced)", "texts that were not UTF-8 (their bad bytes replaced)"),
        counted(mended[1], "field cut short (read as far as it went)", "fields cut short (read as far as they went)"),
        counted(mended[2], "trace or span id of the wrong length (kept as no value)", "trace or span ids of the wrong length (kept as no value)"),
    ]
    .into_iter()
    .flatten()
    .collect();
    let requests = match requests {
        1 => "1 earlier request".to_string(),
        n => format!("{n} earlier requests"),
    };
    format!("every row was taken; in {requests} on this connection for this table something malformed inside records was mended: {}", what.join(", "))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn what_was_mended_is_told_once() {
        let untold = Untold::default();
        assert_eq!(untold.take(), None);
        untold.add([2, 0, 1]);
        untold.add([1, 0, 0]);
        assert_eq!(untold.take(), Some((2, [3, 0, 1])));
        assert_eq!(untold.take(), None);
        untold.add([0, 1, 0]);
        assert_eq!(untold.take(), Some((1, [0, 1, 0])));
        assert_eq!(
            said(2, [3, 0, 1]),
            "every row was taken; in 2 earlier requests on this connection for this table something malformed inside records was mended: \
             3 texts that were not UTF-8 (their bad bytes replaced), 1 trace or span id of the wrong length (kept as no value)"
        );
        assert_eq!(
            said(1, [0, 1, 0]),
            "every row was taken; in 1 earlier request on this connection for this table something malformed inside records was mended: 1 field cut short (read as far as it went)"
        );
    }
}
