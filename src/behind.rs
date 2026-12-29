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
//! long, once, and once when it is over. And where a server is told how
//! many may wait (`--merge-old-refuse-rows`), the table's senders are told to
//! send again where as many do and have not come down for some time
//! ([`Refusal`]).
//!
//! The rows of a merge that failed wait as those of one that has not begun:
//! until a merge of them goes through, whether its next try is under way or
//! not. So a table whose merges fail does not catch up by that, and one that
//! refuses its senders goes on refusing them. They are said apart, for what
//! helps a table that has too much to merge does not help one that cannot.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::metrics::{Metrics, Part};

/// The rows of a table that wait for a merge of old files or a fold from
/// which on the table is behind, where nobody says another number
/// (`--merge-old-behind-rows`).
pub const BEHIND_ROWS: u64 = 500_000_000;

/// And those from which on a server takes no more of the table's rows until
/// fewer wait, where nobody says another number (`--merge-old-refuse-rows`):
/// zero, for never.
pub const REFUSED_ROWS: u64 = 0;

/// And for how many seconds they have not come down by then, where nobody
/// says another number (`--merge-old-refuse-after-secs`). One merge of old
/// files takes up to two minutes on the machines measured and a fold some
/// minutes, and nothing comes down before the first of them has ended.
pub const REFUSED_AFTER_SECS: f64 = 600.0;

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

/// When a table's senders are told to send again: while [`Refusal::from`]
/// rows or more wait in it, once what it is owed has not come down for
/// [`Refusal::after`].
///
/// That many rows wait in two kinds of table. In one the server cannot do the
/// work of what it is sent, and more wait with every hour. In the other they
/// fell due at one moment, as a day's do when a row comes that is dated ahead
/// (a file is old by the newest time stamp in its table), and the server is
/// working them off. In the second each merge that goes through brings the
/// number under the fewest there have been, and in the first none does before
/// long.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Refusal {
    /// This many rows; the senders are never told so where it is zero.
    pub from: u64,
    pub after: Duration,
}

impl Refusal {
    pub const NEVER: Refusal = Refusal { from: 0, after: Duration::ZERO };
}

/// How far one table is behind, as its merger says it.
pub struct Behind {
    /// The table, as the log names it.
    table: String,
    by: By,
    /// Behind from this many rows on.
    from: u64,
    refusal: Refusal,
    /// For how long before the log says so.
    said_after: Duration,
    metrics: Arc<Metrics>,
    now: Mutex<Now>,
    /// Whether its senders are told to send again.
    refuses: tokio::sync::watch::Sender<bool>,
    /// This table's part of the figures that count those said to be behind
    /// and those whose senders are told so.
    counted: Part,
    refused: Part,
    /// How often [`Behind::refused_from`] was asked.
    #[cfg(test)]
    asked: std::sync::atomic::AtomicU64,
}

/// The rows of a table that its merger has yet to merge, as it says them at a
/// plan ([`Behind::look_at`]).
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Rows {
    /// Those that wait: of merges of old files and folds that are due and
    /// have not begun, that have begun and have no place, and that failed
    /// and have not gone through since.
    pub waiting: u64,
    /// And with them those of the merges and folds at work.
    pub owed: u64,
    /// The same two of the table's rows but those that another writer of it
    /// left behind when it went ([`crate::merger::Merger::keeps`]).
    pub own_waiting: u64,
    pub own_owed: u64,
    /// Of all that wait, those of merges and folds that failed.
    pub failed: u64,
}

#[derive(Default)]
struct Now {
    /// Since when, if it is: since as many rows waited as [`Behind::from`],
    /// until fewer than half as many are owed.
    since: Option<Instant>,
    /// Whether the log says that it is, and that its senders are told to
    /// send again.
    said: bool,
    refusal_said: bool,
    /// The rows of its own that the table was owed when it was opened, and
    /// the fewest it has been since.
    found: Option<u64>,
    least: u64,
    /// While as many rows wait as [`Refusal::from`] and more: the fewest it
    /// has been owed meanwhile, and since when; since before it was opened,
    /// where that is not said.
    low: Option<(u64, Option<Instant>)>,
}

impl std::fmt::Debug for Behind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Behind").field("table", &self.table).field("from", &self.from).finish_non_exhaustive()
    }
}

impl Behind {
    /// Of `table`, behind from `from` rows on, from [`BEHIND_ROWS`] where
    /// that is zero; and its senders told to send again by `refusal`.
    pub fn new(table: String, by: By, from: u64, refusal: Refusal, metrics: Arc<Metrics>) -> Arc<Behind> {
        Arc::new(Behind::said_after(table, by, from, refusal, SAID_AFTER, metrics))
    }

    /// The same, said in the log once it has been so for `said_after`.
    pub(crate) fn said_after(table: String, by: By, from: u64, refusal: Refusal, said_after: Duration, metrics: Arc<Metrics>) -> Behind {
        let from = if from == 0 { BEHIND_ROWS } else { from };
        // A table whose senders are told to send again is behind.
        let from = if refusal.from == 0 { from } else { from.min(refusal.from) };
        Behind {
            table,
            by,
            from,
            refusal,
            said_after,
            metrics,
            now: Default::default(),
            refuses: Default::default(),
            counted: Default::default(),
            refused: Default::default(),
            #[cfg(test)]
            asked: Default::default(),
        }
    }

    /// Whether the table's senders are told to send again.
    pub(crate) fn refuses(&self) -> bool {
        *self.refuses.borrow()
    }

    /// Waits until they are not.
    pub(crate) async fn takes(&self) {
        let _ = self.refuses.subscribe().wait_for(|refuses| !*refuses).await;
    }

    /// Say whether they are.
    fn refuse(&self, refuses: bool) {
        self.refused.set(&self.metrics.tables_refused_behind, u64::from(refuses));
        self.refuses.send_if_modified(|was| std::mem::replace(was, refuses) != refuses);
    }

    /// The table is owed `rows` at `at`. Gives what there is to say of it in
    /// the log: once when the table has been behind for as long as that
    /// takes, and once when it no longer is; and once in between when its
    /// senders are told to send again.
    ///
    /// It is behind from [`Behind::from`] rows that wait on until fewer than
    /// half as many are owed, those at work among them: merges that begin
    /// have merged nothing yet, and what they take may come back.
    pub(crate) fn look_at(&self, rows: Rows, at: Instant) -> Option<String> {
        let mut now = self.now.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let Rows { waiting, owed, failed, .. } = rows;
        // Nothing of it is reached where no sender is ever told so.
        let refused_from = if self.refusal.from == 0 { None } else { self.refused_from(&mut now, rows, at) };
        let refuses = refused_from.is_some();
        self.refuse(refuses);
        if owed < self.from.div_ceil(2) {
            now.refusal_said = false;
            let since = now.since.take()?;
            self.counted.set(&self.metrics.tables_behind, 0);
            return std::mem::take(&mut now.said).then(|| {
                format!("the merges of old files of {} have caught up: {waiting} rows wait for them and for folds, {:.0} s after {} or more did", self.table, at.duration_since(since).as_secs_f64(), self.from)
            });
        }
        if waiting < self.from {
            return None;
        }
        let long = at.duration_since(*now.since.get_or_insert(at));
        let refusal = refuses && !now.refusal_said;
        now.refusal_said |= refuses;
        if !refusal && (now.said || long < self.said_after) {
            return None;
        }
        now.said = true;
        self.counted.set(&self.metrics.tables_behind, 1);
        let helps = match self.by {
            By::Server(places) => format!("the server more processors, or more merges at once (--merge-old-jobs, {places} now), its senders a rate they are held to (--limits), or the table a compactor on a machine of its own (siglake compact)"),
            By::Compactor(places) => format!("this compactor more processors, or more merges at once (--old-jobs, {places} now), or, where it has several tables, another compactor beside it"),
        };
        if let Some(from) = refused_from.filter(|_| refusal) {
            return Some(format!(
                "requests for {} are told to send again (429) while {from} rows or more wait for merges of its old files and for folds of late rows and do not come down, {waiting} now (--merge-old-refuse-rows {}): they have not for {} s (--merge-old-refuse-after-secs), or as many waited when the table was opened. Nothing that was acknowledged is lost, and what is sent again is taken once a merge has brought them down or fewer wait. If merges of the table fail, the lines before this one say why, and it takes no more until they go through. If that is too few rows for it, give {helps}: \"Is my server keeping up\" in docs/running.md. This is said once, until the table has caught up",
                self.table,
                self.refusal.from,
                self.refusal.after.as_secs_f64()
            ));
        }
        // What failed does not go away when fewer rows come, nor with more
        // processors.
        let catches_up = format!("up by itself when fewer rows come. If they keep coming, give {helps}");
        let what_helps = match (failed, waiting.saturating_sub(failed) < self.from) {
            (0, _) => format!("It catches {catches_up}"),
            (_, true) => format!("{failed} of them are of merges that failed, and wait until those go through: the lines before this one say why they fail, and each is tried again within five minutes"),
            (_, false) => format!("{failed} of them are of merges that failed, and wait until those go through: the lines before this one say why they fail, and each is tried again within five minutes. With the others it catches {catches_up}"),
        };
        Some(format!(
            "the merges of old files of {} are behind: {waiting} rows wait for them and for folds of late rows, and the table has not caught up since {} or more did, {:.0} s ago. The rows are stored and can be asked about; until they are merged, questions about older days open more files. {what_helps}: \"Is my server keeping up\" in docs/running.md. This is said once, and again when it is over",
            self.table,
            self.from,
            long.as_secs_f64()
        ))
    }

    /// From how many rows on the table's senders are told to send again, if
    /// they are at `at`: while [`Refusal::from`] wait or more, and what is
    /// owed of them, those at work among them, has been no fewer for
    /// [`Refusal::after`] than the fewest since as many wait. It ends when a
    /// merge brings it under that, though as many wait still, and when fewer
    /// wait. So never more is owed than that fewest and what comes in one such
    /// time. What another writer left behind is not among them: it is none of
    /// these senders', and may be as many as several servers had.
    ///
    /// A table that was owed more than twice that many when it was opened has
    /// its senders told so from a tenth of them more on than the fewest it
    /// has been owed since: a server that is put in the place of one that let
    /// any number wait takes rows as it did, as long as it brings that number
    /// down. One that refused its senders finds that many when it is started
    /// again, and what was at work or came in one such time. Up to twice that
    /// many are taken not to have come down for as long already, and its
    /// senders are told so until fewer wait: given the time anew by each
    /// start, they would be more with each by what comes in it. Where more
    /// comes in it than [`Refusal::from`], beyond what is merged, that server
    /// finds more than twice as many too and is given the time by each start:
    /// over starts there is no bound then.
    fn refused_from(&self, now: &mut Now, rows: Rows, at: Instant) -> Option<u64> {
        #[cfg(test)]
        self.asked.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let Rows { own_waiting, own_owed, .. } = rows;
        let opened = now.found.is_none();
        now.least = if opened { own_owed } else { now.least.min(own_owed) };
        let found = *now.found.get_or_insert(own_owed);
        let from = match found > self.refusal.from.saturating_mul(2) {
            true => self.refusal.from.max(now.least.saturating_add(self.refusal.from / 10)),
            false => self.refusal.from,
        };
        if own_waiting < self.refusal.from || own_owed < from {
            now.low = None;
            return None;
        }
        let (_, since) = *match &mut now.low {
            Some(low) if own_owed >= low.0 => low,
            low => low.insert(if opened { (self.refusal.from, None) } else { (own_owed, Some(at)) }),
        };
        since.is_none_or(|since| at.duration_since(since) >= self.refusal.after).then_some(from)
    }

    /// [`Behind::look_at`], of a table none of whose merges is at work:
    /// `waiting` rows wait, `left` of them another writer's.
    #[cfg(test)]
    pub(crate) fn look(&self, waiting: u64, left: u64, at: Instant) -> Option<String> {
        let own = waiting.saturating_sub(left);
        self.look_at(Rows { waiting, owed: waiting, own_waiting: own, own_owed: own, failed: 0 }, at)
    }

    /// What it was told of when senders are told to send again, and how often
    /// it asked whether they are to be.
    #[cfg(test)]
    pub(crate) fn told(&self) -> (Refusal, u64) {
        (self.refusal, self.asked.load(std::sync::atomic::Ordering::Relaxed))
    }

    /// The table's merger is gone, and nothing says any more how many wait.
    pub(crate) fn gone(&self) {
        *self.now.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = Now::default();
        self.counted.set(&self.metrics.tables_behind, 0);
        self.refuse(false);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::Ordering::Relaxed;

    fn at_once(from: u64) -> Refusal {
        Refusal { from, after: Duration::ZERO }
    }

    /// The log says once that a table is behind, when it has been for five
    /// minutes, and once that it no longer is, when fewer than half as many
    /// rows wait: not at every look, and not of a burst that is soon merged.
    /// A figure counts the tables it says so of, for as long as they are.
    #[test]
    fn a_table_that_stays_behind_is_said_to_be_once_and_once_when_it_has_caught_up() {
        let metrics = Arc::new(Metrics::default());
        let behind = Behind::new("s3://bucket/logs".into(), By::Server(4), 1000, Refusal::NEVER, metrics.clone());
        let other = Behind::new("s3://bucket/other".into(), By::Compactor(8), 0, Refusal::NEVER, metrics.clone());
        let counted = || metrics.tables_behind.load(Relaxed);
        let begun = Instant::now();
        let at = |secs: u64| begun + Duration::from_secs(secs);
        // A burst: four minutes over the mark, and then under half of it.
        for secs in 0..240 {
            assert_eq!(behind.look(5000, 0, at(secs)), None);
        }
        assert_eq!((behind.look(499, 0, at(240)), counted()), (None, 0));
        // Again, and it lasts. Between half of the mark and the mark it is
        // behind as before, and said only while it is over.
        for secs in 300..500 {
            assert_eq!(behind.look(1000, 0, at(secs)), None);
        }
        for secs in 500..620 {
            assert_eq!(behind.look(500, 0, at(secs)), None);
        }
        assert_eq!(counted(), 0);
        let said = behind.look(1200, 0, at(620)).expect("nothing is said");
        assert!(["s3://bucket/logs are behind", "1200 rows wait", "since 1000 or more did, 320 s ago", "--merge-old-jobs, 4 now", "--limits", "siglake compact", "\"Is my server keeping up\""].iter().all(|part| said.contains(part)), "{said}");
        for secs in 621..5000 {
            assert_eq!(behind.look(1_000_000, 0, at(secs)), None);
        }
        assert_eq!((behind.look(500, 0, at(5000)), counted()), (None, 1));
        // The other table's mark is the one of a server told nothing.
        assert_eq!((other.look(BEHIND_ROWS - 1, 0, at(0)), other.look(BEHIND_ROWS - 1, 0, at(1000)), other.look(BEHIND_ROWS, 0, at(1001))), (None, None, None));
        let said = other.look(BEHIND_ROWS, 0, at(1301)).expect("nothing is said");
        assert!(said.contains("--old-jobs, 8 now") && !said.contains("--limits"), "{said}");
        assert_eq!(counted(), 2);
        // Merges that have begun have merged nothing yet.
        let at_work = |owed: u64| Rows { owed, own_owed: owed, ..Rows::default() };
        assert_eq!((behind.look_at(at_work(500), at(5299)), counted()), (None, 2));
        let said = behind.look_at(at_work(499), at(5300)).expect("nothing is said");
        assert!(said.contains("have caught up: 0 rows wait") && said.contains("5000 s after 1000 or more did"), "{said}");
        assert_eq!((behind.look(0, 0, at(5301)), counted()), (None, 1));
        // One that is let go of is counted no longer.
        other.gone();
        assert_eq!(counted(), 0);
    }

    /// A table that is behind for its merges fail is not said to catch up by
    /// itself, nor to need more processors, but by the rows of others that
    /// are too many without them.
    #[test]
    fn a_table_behind_with_merges_that_fail_is_told_what_helps_those() {
        let begun = Instant::now();
        for (failed, says_why, says_more) in [(0, false, true), (1200, true, false), (201, true, false), (200, true, true)] {
            let behind = Behind::new("s3://bucket/logs".into(), By::Server(4), 1000, Refusal::NEVER, Arc::new(Metrics::default()));
            let look = |secs: u64| behind.look_at(Rows { waiting: 1200, owed: 1200, own_waiting: 1200, own_owed: 1200, failed }, begun + Duration::from_secs(secs));
            assert_eq!(look(0), None);
            let said = look(300).expect("nothing is said");
            assert!(said.contains("1200 rows wait") && said.contains("\"Is my server keeping up\""), "{said}");
            assert_eq!(["of them are of merges that failed", "the lines before this one say why", "tried again within five minutes"].map(|part| said.contains(part)), [says_why; 3], "{failed}: {said}");
            assert_eq!(["up by itself when fewer rows come", "more processors", "--merge-old-jobs"].map(|part| said.contains(part)), [says_more; 3], "{failed}: {said}");
        }
    }

    /// A table that far too many rows wait in has its senders told to send
    /// again, whether the log has said by then that it is behind or not, and
    /// until fewer do: once in the log, however often that comes and goes
    /// before the table has caught up.
    #[test]
    fn the_senders_of_a_table_far_behind_are_told_to_send_again_until_fewer_rows_wait() {
        let metrics = Arc::new(Metrics::default());
        let behind = Behind::new("s3://bucket/logs".into(), By::Server(4), 1000, at_once(4000), metrics.clone());
        let begun = Instant::now();
        let at = |secs: u64| begun + Duration::from_secs(secs);
        let figures = || (metrics.tables_behind.load(Relaxed), metrics.tables_refused_behind.load(Relaxed));
        assert_eq!((behind.look(10, 0, at(0)), behind.look(3999, 0, at(1)), behind.refuses(), figures()), (None, None, false, (0, 0)));
        let said = behind.look(4000, 0, at(2)).expect("nothing is said");
        assert!(["requests for s3://bucket/logs are told to send again (429) while 4000 rows or more wait", "4000 now", "--merge-old-refuse-rows 4000", "If merges of the table fail, the lines before this one say why, and it takes no more until they go through", "--merge-old-jobs, 4 now"].iter().all(|part| said.contains(part)), "{said}");
        assert_eq!((behind.refuses(), figures()), (true, (1, 1)));
        for secs in 3..1000 {
            let waiting = if secs % 2 == 0 { 4100 } else { 3900 };
            assert_eq!((behind.look(waiting, 0, at(secs)), behind.refuses()), (None, secs % 2 == 0));
        }
        assert_eq!(figures(), (1, 0));
        assert!(behind.look(499, 0, at(1000)).is_some_and(|said| said.contains("have caught up")));
        assert_eq!((behind.refuses(), figures()), (false, (0, 0)));
        assert!(behind.look(5000, 0, at(1001)).is_some_and(|said| said.contains("told to send again")));
        // The table is let go of: who waits for it is let go of too.
        assert!(behind.refuses());
        behind.gone();
        assert_eq!((behind.refuses(), figures()), (false, (0, 0)));
        // Told so from fewer rows than the log calls behind, it is behind
        // from there on.
        let early = Behind::new("s3://bucket/early".into(), By::Server(4), 0, at_once(300), metrics.clone());
        assert!(early.look(10, 0, at(0)).is_none() && early.look(300, 0, at(1)).is_some_and(|said| said.contains("told to send again")));
        assert!(early.look(149, 0, at(2)).is_some_and(|said| said.contains("have caught up")));
        // Not for what another writer left, however much, though the table is
        // behind with it.
        let left = Behind::new("s3://bucket/left".into(), By::Server(4), 1000, at_once(4000), metrics.clone());
        assert_eq!((left.look(10, 0, at(0)), left.look(50_000, 46_001, at(1)), left.refuses()), (None, None, false));
        assert!(left.look(50_000, 46_001, at(301)).is_some_and(|said| said.contains("are behind")) && !left.refuses());
        assert!(left.look(50_000, 46_000, at(302)).is_some_and(|said| said.contains("told to send again")) && left.refuses());
        // And never, where nobody is to be.
        let never = Behind::new("s3://bucket/never".into(), By::Server(4), 1000, Refusal::NEVER, metrics.clone());
        assert_eq!((never.look(10, 0, at(0)), never.look(u64::MAX, 0, at(1)), never.refuses()), (None, None, false));
        assert_eq!((never.told(), left.told()), ((Refusal::NEVER, 0), (at_once(4000), 4)));
    }

    /// Where they are to be told so only once the rows have not come down for
    /// some time, that is from the last merge on that brought them under the
    /// fewest there had been, and so again from the next: for rows that come
    /// as fast as they are merged or faster, and never for many that came at
    /// once and are merged one after another, whatever comes meanwhile. A
    /// merge that has begun brings nothing down.
    #[test]
    fn the_senders_are_told_so_once_the_rows_have_not_come_down_for_so_long() {
        let after = Duration::from_secs(600);
        let metrics = Arc::new(Metrics::default());
        let new = || Behind::new("s3://bucket/logs".into(), By::Server(4), 0, Refusal { from: 4000, after }, metrics.clone());
        let begun = Instant::now();
        let at = |secs: u64| begun + Duration::from_secs(secs);
        // More with every second.
        let behind = new();
        assert_eq!(behind.look(0, 0, at(0)), None);
        for secs in 1..=600 {
            // The log says once that it is behind.
            assert_eq!((behind.look(3999 + secs, 0, at(secs)).is_some(), behind.refuses()), (secs == 301, false), "{secs} s");
        }
        let said = behind.look(4600, 0, at(601)).expect("nothing is said");
        assert!(["while 4000 rows or more wait", "do not come down, 4600 now", "for 600 s (--merge-old-refuse-after-secs)"].iter().all(|part| said.contains(part)) && behind.refuses(), "{said}");
        // Fewer than there were a moment ago, and as few as there ever were.
        for waiting in [4300, 4000] {
            behind.look(waiting, 0, at(700));
            assert!(behind.refuses());
        }
        // Fewer than wait at all from which on that is looked at: from there
        // it begins anew.
        behind.look(3999, 0, at(710));
        assert!(!behind.refuses());
        for (waiting, secs, refuses) in [(5000, 720, false), (9000, 1319, false), (9000, 1320, true)] {
            behind.look(waiting, 0, at(secs));
            assert_eq!(behind.refuses(), refuses, "{secs} s");
        }

        // Many at once, and merges that go through before long.
        let behind = new();
        behind.look(0, 0, at(0));
        let mut waiting = 20_000;
        for secs in (100..90_000).step_by(100) {
            waiting = if secs % 500 == 0 { waiting - 180 } else { waiting + 20 };
            behind.look(waiting, 0, at(secs));
            assert!(!behind.refuses(), "{waiting} after {secs} s");
        }
        assert!(waiting < 4000, "{waiting}");
        // And where they go through no more; the first that does ends it,
        // though more than enough wait still, for as long again.
        let behind = new();
        let at_work = |waiting: u64, owed: u64| Rows { waiting, owed, own_waiting: waiting, own_owed: owed, failed: 0 };
        for (rows, secs, refuses) in [
            (at_work(0, 0), 0, false),
            (at_work(20_000, 20_000), 10, false),
            (at_work(19_000, 20_000), 20, false),
            (at_work(19_000, 20_000), 609, false),
            (at_work(20_000, 20_000), 610, true),
            (at_work(18_000, 20_000), 700, true),
            (at_work(18_000, 19_000), 710, false),
            (at_work(20_000, 21_000), 1309, false),
            (at_work(20_000, 21_000), 1310, true),
            (at_work(3999, 21_000), 1311, false),
        ] {
            behind.look_at(rows, at(secs));
            assert_eq!(behind.refuses(), refuses, "{secs} s");
        }

        // Waiting in the table when it is opened, they have not come down for
        // as long as nobody knows, and its senders are told so until fewer
        // wait: a start does not give them the time again. Of more than twice
        // as many it does, once they grow.
        let behind = new();
        for (waiting, secs, refuses) in [(5000, 0, true), (4000, 10, true), (3999, 20, false), (4000, 30, false), (4000, 629, false), (4000, 630, true)] {
            behind.look(waiting, 0, at(secs));
            assert_eq!(behind.refuses(), refuses, "{secs} s");
        }
        let behind = new();
        for (waiting, secs, refuses) in [(20_000, 0, false), (20_399, 5000, false), (20_400, 6000, false), (20_400, 6599, false), (20_400, 6600, true), (20_399, 6601, false)] {
            behind.look(waiting, 0, at(secs));
            assert_eq!(behind.refuses(), refuses, "{secs} s");
        }
    }

    /// What another writer left behind, which this server merges for it, is
    /// not looked at for whether the rows of a table's own senders have come
    /// down: neither do those senders have the time again for a merge of the
    /// other's files, nor are they told to send again while their own come down
    /// and more of the other's fall due.
    #[test]
    fn the_rows_another_writer_left_say_nothing_of_whether_a_tables_own_come_down() {
        let after = Duration::from_secs(600);
        let begun = Instant::now();
        let refused = |own: &dyn Fn(u64) -> u64, left: &dyn Fn(u64) -> u64| {
            let behind = Behind::new("s3://bucket/logs".into(), By::Server(4), 0, Refusal { from: 4000, after }, Arc::new(Metrics::default()));
            behind.look(0, 0, begun);
            (10..=3010).step_by(100).find(|&secs| {
                behind.look(own(secs) + left(secs), left(secs), begun + Duration::from_secs(secs));
                behind.refuses()
            })
        };
        // Their own do not come down, and the other's do with every look.
        assert_eq!(refused(&|_| 5000, &|secs| 9000 - secs), Some(610));
        // Their own do, and more of the other's fall due than of theirs are
        // merged.
        assert_eq!(refused(&|secs| 9000 - secs, &|secs| 2 * secs), None);
    }

    /// What waited in a table before its server was started is not held
    /// against its senders, as long as it grows no more: where it is more than
    /// twice what may wait. Less is what a server leaves that refused them
    /// as soon as that many did, and one that is started again and again takes
    /// no more each time.
    #[test]
    fn what_a_start_finds_waiting_is_not_held_against_the_tables_senders() {
        let behind = Behind::new("s3://bucket/logs".into(), By::Server(4), 1000, at_once(4000), Arc::new(Metrics::default()));
        let at = Instant::now();
        let refuses = |waiting: u64| {
            behind.look(waiting, 0, at);
            behind.refuses()
        };
        // Found with 20,000, it takes rows until a tenth of the setting more
        // wait; brought down to 10,000, until 10,400 do.
        assert_eq!([20_000, 20_399, 20_400, 19_000, 10_000, 10_399, 10_400].map(refuses), [false, false, true, false, false, false, true]);
        // And once that is no more than the setting, the setting is the bound.
        assert_eq!([3600, 3999, 4000, 3000, 3999, 4000].map(refuses), [false, false, true, false, false, true]);
        // Merges that begin and fail, or are ended where they are, bring
        // nothing down and nothing back.
        let behind = Behind::new("s3://bucket/logs".into(), By::Server(4), 1000, at_once(4000), Arc::new(Metrics::default()));
        for waiting in [15_000, 20_000, 15_000, 20_000] {
            behind.look_at(Rows { waiting, owed: 20_000, own_waiting: waiting, own_owed: 20_000, failed: 0 }, at);
            assert!(!behind.refuses(), "{waiting}");
        }
        // Twenty starts, each sent rows until it takes no more, and nothing
        // merged between them.
        let mut waiting = 0;
        for start in 1..=20 {
            let behind = Behind::new("s3://bucket/logs".into(), By::Server(4), 1000, at_once(4000), Arc::new(Metrics::default()));
            behind.look(waiting, 0, at);
            while !behind.refuses() {
                waiting += 100;
                behind.look(waiting, 0, at);
            }
            assert_eq!(waiting, 4000, "start {start}");
        }
    }
}
