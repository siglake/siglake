//! Whether a table's server keeps up with its merges of old files and its
//! folds of late rows.
//!
//! Rows can be asked about once they are committed, and the files of fresh
//! commits are put together right behind that. What comes later is put off:
//! the files of days long past are merged into larger ones, and late rows
//! are folded into their days, with what the ingest leaves of the machine
//! ([`crate::merger::old_room`]). A server that takes rows as fast as it
//! can may owe more of that work every second than it does, and goes on so
//! for as long as the rows come. Nothing is lost by it and nothing waits on
//! the server's own disk: the rows are in the store. But the table keeps
//! ever more files, a question about older days opens them, and the work
//! put off has to be done some time.
//!
//! So each table's merger says here how many rows wait, at each of its
//! plans, and this says in the log when that has been too many for too
//! long, once, and once when it is over.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::metrics::{Metrics, Part};

/// The rows of a table that wait for a merge of old files or a fold from
/// which on the table is behind, where nobody says another number
/// (`--merge-old-behind-rows`).
pub const BEHIND_ROWS: u64 = 500_000_000;

/// How long a table has been behind before the log says so. A server that
/// was sent much at once is behind for a minute or two and catches up.
const SAID_AFTER: Duration = Duration::from_secs(300);

/// What does a table's merges of old files, which decides what helps when
/// they are too few.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum By {
    /// The server that takes the rows, this many at once at the most.
    Server(usize),
    /// A compactor, this many at once at the most.
    Compactor(usize),
}

/// How far one table is behind, as its merger says it.
pub struct Behind {
    /// The table, as the log names it.
    table: String,
    by: By,
    /// Behind from this many rows on.
    from: u64,
    /// For how long before the log says so.
    said_after: Duration,
    metrics: Arc<Metrics>,
    now: Mutex<Now>,
    /// This table's part of the figure that counts those said to be behind.
    counted: Part,
}

#[derive(Default)]
struct Now {
    /// Since when, if it is: since as many rows waited as [`Behind::from`],
    /// until fewer than half of them do.
    since: Option<Instant>,
    /// Whether the log says that it is.
    said: bool,
}

impl std::fmt::Debug for Behind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Behind").field("table", &self.table).field("from", &self.from).finish_non_exhaustive()
    }
}

impl Behind {
    /// Of `table`, behind from `from` rows on; from [`BEHIND_ROWS`] where
    /// that is zero.
    pub fn new(table: String, by: By, from: u64, metrics: Arc<Metrics>) -> Arc<Behind> {
        Arc::new(Behind::said_after(table, by, from, SAID_AFTER, metrics))
    }

    /// The same, said in the log once it has been so for `said_after`.
    pub(crate) fn said_after(table: String, by: By, from: u64, said_after: Duration, metrics: Arc<Metrics>) -> Behind {
        Behind { table, by, from: if from == 0 { BEHIND_ROWS } else { from }, said_after, metrics, now: Default::default(), counted: Default::default() }
    }

    /// `waiting` rows of the table wait at `at`. Gives what there is to say
    /// of it in the log: once when the table has been behind for
    /// as long as that takes, and once when it no longer is.
    pub(crate) fn look(&self, waiting: u64, at: Instant) -> Option<String> {
        let mut now = self.now.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if waiting < self.from.div_ceil(2) {
            let since = now.since.take()?;
            self.counted.set(&self.metrics.tables_behind, 0);
            return std::mem::take(&mut now.said).then(|| {
                format!("the merges of old files of {} have caught up: {waiting} rows wait for them and for folds, after {:.0} s with more", self.table, at.duration_since(since).as_secs_f64())
            });
        }
        if waiting < self.from {
            return None;
        }
        let long = at.duration_since(*now.since.get_or_insert(at));
        if now.said || long < self.said_after {
            return None;
        }
        now.said = true;
        self.counted.set(&self.metrics.tables_behind, 1);
        let helps = match self.by {
            By::Server(places) => format!("the server more processors, or more merges at once (--merge-old-jobs, {places} now), its senders a rate they are held to (--limits), or the table a compactor on a machine of its own (siglake compact)"),
            By::Compactor(places) => format!("this compactor more processors, or more merges at once (--old-jobs, {places} now), or, where it has several tables, another compactor beside it"),
        };
        Some(format!(
            "the merges of old files of {} are behind: {waiting} rows wait for them and for folds of late rows, and it has been {} or more for {:.0} s. The rows are stored and can be asked about; until they are merged, questions about older days open more files. It catches up by itself when fewer rows come. If they keep coming, give {helps}: \"Is my server keeping up\" in docs/running.md. This is said once, and again when it is over",
            self.table,
            self.from,
            long.as_secs_f64()
        ))
    }

    /// The table's merger is gone, and nothing says any more how many wait.
    pub(crate) fn gone(&self) {
        *self.now.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = Now::default();
        self.counted.set(&self.metrics.tables_behind, 0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::Ordering::Relaxed;

    /// The log says once that a table is behind, when it has been for five
    /// minutes, and once that it no longer is, when fewer than half as many
    /// rows wait: not at every look, and not of a burst that is soon merged.
    /// A figure counts the tables it says so of, for as long as they are.
    #[test]
    fn a_table_that_stays_behind_is_said_to_be_once_and_once_when_it_has_caught_up() {
        let metrics = Arc::new(Metrics::default());
        let behind = Behind::new("s3://bucket/logs".into(), By::Server(4), 1000, metrics.clone());
        let other = Behind::new("s3://bucket/other".into(), By::Compactor(8), 0, metrics.clone());
        let counted = || metrics.tables_behind.load(Relaxed);
        let begun = Instant::now();
        let at = |secs: u64| begun + Duration::from_secs(secs);
        // A burst: four minutes over the mark, and then under half of it.
        for secs in 0..240 {
            assert_eq!(behind.look(5000, at(secs)), None);
        }
        assert_eq!((behind.look(499, at(240)), counted()), (None, 0));
        // Again, and it lasts. Between half of the mark and the mark it is
        // behind as before, and said only while it is over.
        for secs in 300..500 {
            assert_eq!(behind.look(1000, at(secs)), None);
        }
        for secs in 500..620 {
            assert_eq!(behind.look(500, at(secs)), None);
        }
        assert_eq!(counted(), 0);
        let said = behind.look(1200, at(620)).expect("nothing is said");
        assert!(["s3://bucket/logs are behind", "1200 rows wait", "1000 or more for 320 s", "--merge-old-jobs, 4 now", "--limits", "siglake compact", "\"Is my server keeping up\""].iter().all(|part| said.contains(part)), "{said}");
        for secs in 621..5000 {
            assert_eq!(behind.look(1_000_000, at(secs)), None);
        }
        assert_eq!((behind.look(500, at(5000)), counted()), (None, 1));
        // The other table's mark is the one of a server told nothing.
        assert_eq!((other.look(BEHIND_ROWS - 1, at(0)), other.look(BEHIND_ROWS - 1, at(1000)), other.look(BEHIND_ROWS, at(1001))), (None, None, None));
        let said = other.look(BEHIND_ROWS, at(1301)).expect("nothing is said");
        assert!(said.contains("--old-jobs, 8 now") && !said.contains("--limits"), "{said}");
        assert_eq!(counted(), 2);
        let said = behind.look(499, at(5300)).expect("nothing is said");
        assert!(said.contains("have caught up: 499 rows wait") && said.contains("after 5000 s"), "{said}");
        assert_eq!((behind.look(0, at(5301)), counted()), (None, 1));
        // One that is let go of is counted no longer.
        other.gone();
        assert_eq!(counted(), 0);
    }
}
