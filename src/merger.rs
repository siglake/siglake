//! Merging behind ingest.
//!
//! The committer is the one that puts rows in the table from this server, so
//! it is also the one that puts merged files in their sources' place. After
//! each of its commits it asks the merge policy which commits are due, hands
//! each to a task on the merge runtime, and when a merge ends it replaces
//! that merge's sources in one snapshot.
//!
//! Several servers may write one table. Each merges the commits that bear
//! its own name and leaves the others' alone, as a Quickwit node merges the
//! splits it made: no two servers merge the same files, and none has to ask
//! another which it is merging. A commit of rows and a commit of merged
//! files from two servers meet only at the table's version, where the later
//! one tries again on top of the earlier.
//!
//! A file ingest has just stored is still in memory. Its bytes are kept, up
//! to a budget, until its commit is merged, so a merge of fresh files reads
//! nothing back from the store.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use bytes::Bytes;
use futures_util::future::try_join_all;
use tokio::runtime::Handle;
use tokio::sync::Semaphore;

use crate::batch::Shape;
use crate::behind::{Behind, Rows};
use crate::iceberg::{CommitOutcome, DataFile, LiveFile, ManifestRef, Table, Taken};
use crate::fold::{Crowded, TooLong};
use crate::merge::{fold_of, late_rows_a_day, left_writers, merge_within, newest_ns, of_writer, plan_but, settled, Commit, MergeSource, Merged, PastPositions, Policy, Task, Waiting};
use crate::metrics::Metrics;
use crate::sink::{Store, StoredFile};
use crate::work::Work;

#[derive(Debug, Clone)]
pub struct MergeConfig {
    /// Which commits are put together, and when.
    pub policy: Policy,
    /// Merged files being built at once.
    pub jobs: usize,
    /// Merges of files of days long past under way at once, at most: see
    /// [`old_room`].
    pub old_jobs: usize,
    /// Source files being fetched at once for a merged file, of those whose
    /// bytes are not at hand.
    pub fetches: usize,
    /// Bytes of committed files kept in memory for the merges to come.
    pub keep_bytes: u64,
    /// How long after another writer's last commit the server that keeps
    /// the table takes that writer for gone and merges what it left
    /// ([`Merger::keeps`]). Never, when `None`.
    pub left_after: Option<std::time::Duration>,
    /// With no rows committed for this long, the commits the policy would
    /// have wait for more are merged too ([`crate::merge::Waiting::Settle`]):
    /// a table at rest is not left with the small files of its last
    /// minutes. Never, when `None`.
    pub quiet: Option<std::time::Duration>,
    /// The runtime merges run on.
    pub runtime: Handle,
    /// How late rows are written again where they are folded into their
    /// days ([`Policy::fold_late`]). Without it none are, whatever the
    /// policy says.
    pub fold: Option<crate::fold::Fold>,
}

/// Whose commits a merger takes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Scope {
    /// Those that bear its own name and, while it keeps the table, those
    /// of the writers that have left: a server that ingests.
    #[default]
    Own,
    /// The files of days long past, whoever wrote them, and what the
    /// writers that have left had waiting: a compactor beside servers that
    /// merge their own fresh commits and nothing else.
    Old,
    /// Every commit of every writer: a compactor beside servers that merge
    /// nothing.
    All,
}

/// A merge that has ended: what it was of, the kept bytes it held, the
/// files it made, and of one of old files the memory it was let have.
pub(crate) type Finished = (Task, u64, Result<Vec<Merged>>, Option<Arc<Memory>>);

pub(crate) struct Merger {
    cfg: MergeConfig,
    store: Store,
    shape: Shape,
    column_stats: bool,
    metrics: Arc<Metrics>,
    /// The writer whose commits are merged here: every commit, when `None`.
    writer: Option<String>,
    /// Whether this server keeps the table for now: see [`Merger::keeps`].
    keeps: bool,
    /// Whether its compactor is stopping: see [`Merger::stop`].
    stops: bool,
    /// Whether merges have put files in the table since that was last
    /// asked ([`Merger::changed`]).
    changed: bool,
    /// Whose commits are merged here: see [`Merger::take`].
    scope: Scope,
    /// The rows of the merges under way, those waiting for a place among
    /// them, and of these the rows of merges of old files.
    rows_under_way: u64,
    old_rows_under_way: u64,
    /// What this merger last said of how it stands, in the figures that the
    /// mergers of a server's tables make up together: bytes held, writers
    /// left, old rows waiting, merges and old merges under way, their rows,
    /// the merges that wait after a failure, whether this table's merges
    /// are held to fewer bytes for one word's positions, with the bytes
    /// ([`Merger::hold`]), and the old rows of merges that failed.
    said: [crate::metrics::Part; 10],
    /// The bytes of committed files and of their indexes, by the files'
    /// locations, and the order they came in.
    kept: HashMap<String, (Bytes, Option<Bytes>)>,
    order: VecDeque<String>,
    /// Bytes kept, and those the merges under way were given.
    held: u64,
    /// Manifests whose files are being merged.
    busy: HashSet<String>,
    /// The rows of each commit that a merge of old files or a fold under way
    /// is reading, by its manifest.
    old_busy: HashMap<String, u64>,
    under_way: usize,
    /// Of those under way, the merges of files of days long past. They
    /// have places of their own: they neither wait for the merges behind
    /// ingest nor have them wait. How many there may be follows the
    /// processors the server leaves idle ([`old_room`]).
    old_under_way: usize,
    /// Of those, the folds; and whether the last begun was one.
    folds_under_way: usize,
    fold_last: bool,
    /// Whether they are to catch up ([`CatchUp`]), and what this merger
    /// last said there of its own rows that wait.
    catch_up: Arc<CatchUp>,
    waiting_said: crate::metrics::Part,
    old_slot: Arc<Semaphore>,
    /// How many of the places all the tables' may have at once
    /// ([`AtWork`]), where there is more than one.
    at_work: Option<Arc<AtWork>>,
    /// The machine's processors, how many of them the server kept busy
    /// between its last two looks, and the last look: when, and the
    /// processor seconds the server had used by then.
    cores: f64,
    busy_cores: f64,
    looked: (Instant, f64),
    /// The memory the merges of old files under way need ([`need_of`]),
    /// and what they may need together: a quarter of the machine's.
    old_need: u64,
    old_budget: u64,
    /// What they need in all the mergers this one shares its places with,
    /// itself among them ([`Memory`]).
    old_need_all: Arc<AtomicU64>,
    /// What all of them at work need, which the batches leave them
    /// ([`crate::held`]).
    needs: Arc<AtomicU64>,
    room: Room,
    slots: Arc<Semaphore>,
    done_tx: flume::Sender<Finished>,
    pub(crate) done_rx: flume::Receiver<Finished>,
    /// The merges that failed and have not gone through since, by each
    /// of the commits they were of ([`Merger::fail`]), and how many have
    /// failed in all, which is what tells one of them from another here.
    after: HashMap<String, Failed>,
    failed: u64,
    /// What a merge of old files or a fold needs that was due at the last
    /// plan and did not begin, the least of them; when a merge that failed
    /// is to be tried again, the first of them; and when it was last looked
    /// whether one of either can begin ([`Merger::due_again`]).
    put_off: Option<u64>,
    retry: Option<Instant>,
    looked_again: Instant,
    /// The stored bytes the sources of one merged file of this table may
    /// come to since a merge of it was refused for one word's positions
    /// ([`Merger::hold`]); zero where none was.
    bound_for_positions: u64,
    /// The fewest such a refusal holds them to: [`POSITIONS_BOUND_LEAST`].
    pub(crate) least_for_positions: u64,
    /// What the rows of a commit are with every value written out, of the
    /// commits of folds refused for that ([`crate::fold::TooLong`]), and of
    /// one that was refused by itself more than there is: no fold takes it
    /// again while this server runs.
    in_full: HashMap<String, u64>,
    /// How often a merge that failed had the table read anew
    /// ([`Merger::settle`]), for the tests.
    #[cfg(test)]
    pub(crate) read_anew: u64,
    /// What the log was told of each failure, for the tests.
    #[cfg(test)]
    pub(crate) told: Vec<String>,
    /// Told at each plan how many rows wait ([`Merger::watched`]), and of
    /// those the rows of this merger's merges that have begun and have no
    /// place.
    behind: Option<Arc<Behind>>,
    without_place: Arc<AtomicU64>,
    /// Said once the table is being closed: a merge still waiting for its
    /// place then gives up ([`Left`]).
    leaving: tokio::sync::watch::Sender<bool>,
    /// Said while the work on old files under way is being ended where it
    /// is ([`Merger::end`], [`Stopped`]).
    stopping: tokio::sync::watch::Sender<bool>,
    /// The commits of merges under way that the table no longer names, as
    /// last looked ([`Merger::look_at_those_under_way`]): the merges they are
    /// of end where they are ([`Overtaken`]).
    gone: tokio::sync::watch::Sender<HashSet<String>>,
    /// The newest version of the table that was looked at for that.
    looked_at: u64,
}

/// What a merge ends with that was still waiting for its place when its
/// table was closed. It had read and stored nothing: its commits are as
/// they were, for whoever writes the table next. A server of hundreds of
/// tables has as many merges waiting for the few places they share, and
/// one that is told to end is not to wait for each of them to be done.
#[derive(Debug)]
pub(crate) struct Left;

impl std::fmt::Display for Left {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the table was closed before the merge had its place")
    }
}

impl std::error::Error for Left {}

/// What work on old files ends with that was ended where it was, by a
/// server that is ending or a table being closed ([`Merger::end`]). What
/// it had begun to send is given up in the store, its commits are as they
/// were, and nothing has failed.
#[derive(Debug)]
pub(crate) struct Stopped;

impl std::fmt::Display for Stopped {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the merge was ended where it was, with its table being closed")
    }
}

impl std::error::Error for Stopped {}

/// What a merge ends with that was ended where it was because another
/// writer had taken a commit of it out of the table: what it was making
/// could not be put there. What it had begun to send is given up in the
/// store, its other commits are as they were, and nothing has failed.
#[derive(Debug)]
pub(crate) struct Overtaken;

impl std::fmt::Display for Overtaken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("another writer has taken a commit of the merge out of the table")
    }
}

impl std::error::Error for Overtaken {}

/// How long a table being closed waits for the work on old files it ends
/// where it is. It then waits as long again for what that had begun to
/// send to be given up in the store ([`Store::uploads_settled`]).
const END_WITHIN: Duration = Duration::from_secs(20);

/// How long a table being closed waits for its merges before the log says
/// that it does: one about to end, and one given up for want of its place,
/// are no wait to speak of.
const SAYS_AFTER: Duration = Duration::from_millis(500);

/// How long a merge that failed is not made again: this long after it
/// first fails, twice as long after each time more, and this at the most.
const AFTER_FAILURE: Duration = Duration::from_millis(if cfg!(test) { 20 } else { 500 });
pub(crate) const AFTER_FAILURES_MOST: Duration = Duration::from_secs(300);

/// How often it is looked whether what could not begin at a plan can begin
/// now ([`Merger::due_again`]), and how long after its files could not be
/// listed a table is planned again.
const AGAIN: Duration = Duration::from_secs(1);
const UNLISTED: Duration = if cfg!(test) { Duration::from_millis(100) } else { Duration::from_secs(10) };

/// And one put off because the scratch disk is too full ([`Crowded`]).
const CROWDED: Duration = if cfg!(test) { Duration::from_millis(100) } else { AFTER_FAILURES_MOST };

/// After how many failures in the same way, one after another, the log
/// says of a merge that it will not go through by itself.
pub(crate) const ALIKE_PLAIN: u32 = 5;

/// The fewest stored bytes a refusal for one word's positions holds a
/// table's merges to ([`Merger::hold`]): one that reckons less lowers the
/// bound to this and no further.
///
/// What a bound leaves as it is, it leaves by the commit. A commit with
/// a file of half the bound or more, and one whose files pass the bound
/// together, is settled whole ([`crate::merge::settled`]), and settled
/// commits are listed in gathered manifests, whose files no merge takes
/// again ([`crate::upkeep::gather`]). So what is left for a bound is,
/// once gathered, left for good: no start and no larger bound brings it
/// back into a merge. That is a file alone in its commit from half the
/// bound up, and every file of a commit of several, whatever its size,
/// where one of them is of half the bound or they pass the bound
/// together. A commit is a batch of ingest, or what one merge put in the
/// table, which is a large file and a small one where its rows were of
/// two days. A bound that went down with whatever was reckoned would
/// leave a table's ordinary small files so, after one burst of rows that
/// carry much of one word for a stored byte.
///
/// At a gibibyte a file left alone in its commit is of 512 MiB stored or
/// more. That is over ten million rows of logs as a billion of them are
/// stored here, at 42 bytes a row, which is what a merge behind ingest
/// aims for; and of whole conversations sent as one record each it is
/// some twenty of a worker's files, at 27 MB. Smaller files are left
/// with it only in the commits of several that it settles: beside a file
/// of 512 MiB, or a gibibyte of them in one commit. Those conversations
/// reckon 4.2 GB, four times this: a table comes down to it only where a
/// stored byte carries four times as much of one word as theirs does,
/// fewer than 0.286 stored bytes for a byte of the word's positions
/// where they have 1.12. And a merge refused at it has failed as any
/// other that fails, with its wait, and says what was reckoned for it
/// ([`Merger::fail`]): what it cost is its sources' footers and their
/// indexes' directories, an index of 4 MiB or less being read whole, and
/// not their rows.
pub(crate) const POSITIONS_BOUND_LEAST: u64 = 1 << 30;

#[cfg(test)]
thread_local! {
    /// For a test, which makes no file of a gibibyte: what the mergers
    /// made on this thread take for [`POSITIONS_BOUND_LEAST`]
    /// ([`Merger::new`]), while a [`LeastHere`] says otherwise.
    static BOUND_LEAST_HERE: std::cell::Cell<u64> = const { std::cell::Cell::new(POSITIONS_BOUND_LEAST) };
}

/// A test's own least for the mergers made on its thread, until this is
/// let go of. A test that takes one asks the merger it makes what it took:
/// one made on another thread has the least it is released with.
#[cfg(test)]
pub(crate) struct LeastHere(u64);

#[cfg(test)]
impl LeastHere {
    pub(crate) fn of(least: u64) -> LeastHere {
        LeastHere(BOUND_LEAST_HERE.replace(least))
    }
}

#[cfg(test)]
impl Drop for LeastHere {
    fn drop(&mut self) {
        BOUND_LEAST_HERE.set(self.0);
    }
}

/// What a refusal that reckons `reckoned` stored bytes makes of a bound of
/// `was`, nought for none, where no refusal lowers a bound past `least`:
/// the bound from here on, or nothing where it lowers none. Under `least`
/// it gives `least`; at `least`, or under a bound given by hand below it,
/// nothing, and the bound is not raised to it; and where there is no bound
/// the first that is reckoned.
fn lowered(reckoned: u64, was: u64, least: u64) -> Option<u64> {
    let bound = reckoned.max(least);
    (was == 0 || bound < was).then_some(bound)
}

/// How long a merge that has failed `failures` times running waits.
fn wait_after(failures: u32) -> Duration {
    AFTER_FAILURE.saturating_mul(1 << (failures.max(1) - 1).min(20)).min(AFTER_FAILURES_MOST)
}

/// A merge that failed, to each of the commits it was of.
#[derive(Clone, Debug)]
struct Failed {
    /// Which of its merger's failed merges it was.
    merge: u64,
    /// How many merges of this commit have failed one after another, and
    /// how many of the last of them in the same way ([`way_of`]).
    failures: u32,
    alike: u32,
    way: String,
    /// The commit's rows, where the merge was one of old files or a fold.
    old_rows: u64,
    /// When a merge may take the commit again.
    not_before: Instant,
    /// What the merge was, and the first of its files.
    what: &'static str,
    first: String,
}

/// A merge that failed and has not gone through since: one its table is
/// owed, whether it still waits or is due again.
#[derive(Clone, Debug)]
pub(crate) struct Owed {
    pub(crate) what: &'static str,
    /// The first of its files, and how many commits it was of.
    pub(crate) first: String,
    pub(crate) commits: usize,
    /// How many times running it has failed, how many of the last in the
    /// same way, and that way.
    pub(crate) failures: u32,
    pub(crate) alike: u32,
    pub(crate) way: String,
}

impl Owed {
    /// Whether it has failed in the same way so many times that being
    /// tried again will not mend it ([`ALIKE_PLAIN`]).
    pub(crate) fn plain(&self) -> bool {
        self.alike >= ALIKE_PLAIN
    }

    pub(crate) fn said(&self) -> serde_json::Value {
        serde_json::json!({"what": self.what, "first_file": self.first, "commits": self.commits, "failures": self.failures, "alike": self.alike, "way": self.way})
    }
}

/// The way a merge failed, to tell a failure like the last from another.
/// Where it was the store's: whether the store pushed back
/// ([`crate::sink::pushes_back`]: it had too much, failed on its own side
/// or gave no answer, which are one way whatever it said each time), or
/// refused the request for itself, and then which kind of refusal, with
/// its status where the store's client gives it no kind of its own. Else
/// what was said at the bottom of it, less its numbers.
fn way_of(err: &anyhow::Error) -> String {
    use object_store::Error as Stores;
    let Some(store) = err.chain().find_map(|cause| cause.downcast_ref::<Stores>()) else {
        return err.root_cause().to_string().chars().filter(|c| !c.is_ascii_digit()).take(200).collect();
    };
    if crate::sink::pushes_back(err) {
        return "the store pushes back".to_owned();
    }
    let kind = match store {
        Stores::NotFound { .. } => "no such object".to_owned(),
        Stores::AlreadyExists { .. } => "the object is there already".to_owned(),
        Stores::Precondition { .. } | Stores::NotModified { .. } => "a condition not met".to_owned(),
        Stores::PermissionDenied { .. } | Stores::Unauthenticated { .. } => "not permitted".to_owned(),
        Stores::NotSupported { .. } | Stores::NotImplemented { .. } => "not supported".to_owned(),
        Stores::Generic { .. } => match crate::sink::refused_with(err) {
            Some(status) => format!("status {status}"),
            None => "of no kind its client names".to_owned(),
        },
        _ => "of another kind".to_owned(),
    };
    format!("the store refuses the request: {kind}")
}

/// A merge, as the log names it when it fails.
struct Tried {
    what: &'static str,
    manifests: Vec<String>,
    /// The rows of each, where it was a merge of old files or a fold.
    old_rows: Vec<u64>,
    files: usize,
    rows: u64,
    first: String,
}

impl Tried {
    fn of(task: &Task) -> Tried {
        let what = match (task.fold, task.old) {
            (true, _) => "a fold of late rows",
            (false, true) => "a merge of old files",
            (false, false) => "a merge",
        };
        Tried {
            what,
            manifests: task.manifests.iter().map(|(manifest, _)| manifest.path.clone()).collect(),
            old_rows: task.manifests.iter().map(|(_, files)| if task.old { files.iter().map(|file| file.rows).sum() } else { 0 }).collect(),
            files: task.outputs.iter().map(Vec::len).sum(),
            rows: rows_of(task),
            first: task.outputs.iter().flatten().next().map(|file| file.path.clone()).unwrap_or_default(),
        }
    }

    /// Whether a commit of it is among those that were gone.
    fn lost(&self, taken: &Taken) -> bool {
        taken.0.iter().any(|gone| self.manifests.contains(gone))
    }
}

/// A merge that has ended and whose files are to go to the table, and what
/// is counted of it once they are there.
pub(crate) struct Made {
    tried: Tried,
    old: bool,
    fold: bool,
    bound: bool,
    replaced: Vec<(ManifestRef, Vec<LiveFile>)>,
    added: Vec<DataFile>,
}

impl Made {
    pub(crate) fn of(task: Task, added: Vec<DataFile>) -> Made {
        Made { tried: Tried::of(&task), old: task.old, fold: task.fold, bound: task.bound, replaced: task.manifests, added }
    }
}

/// Put what these merges made in their sources' place, in one change of the
/// table, and give what the change came to with the merges it was of, or
/// nothing where none of them is put in by this. Those that are not are given
/// to `failed`, with why, as soon as it is known of them.
///
/// Where another writer has taken commits of some of them out of the table
/// it refuses the change and names every commit that is gone ([`Taken`]). It
/// does so only where no try at the change was made: one whose answer was
/// lost is known by then not to have been. (Were one made after all no row
/// would be there twice: a change goes in only where every commit it takes
/// out still stands, and takes them all.) Those merges have lost, and no
/// other has, and the others are put in by a change without them. That may be
/// refused in its turn, for a commit that went meanwhile: each time there is
/// one merge less at the least, so there are no more tries than merges.
///
/// After any other end nothing is tried again here. Where the answer to the
/// change did not come and the table no longer says whether it was made
/// ([`crate::iceberg::NotKnown`]) these merges may be in it, and where it
/// failed otherwise nothing says which of them it failed for.
pub(crate) async fn put_in(table: &mut Table, mut made: Vec<Made>, mut failed: impl FnMut(Vec<Made>, anyhow::Error)) -> Option<(CommitOutcome, Vec<Made>)> {
    let mut replaced: Vec<(ManifestRef, Vec<LiveFile>)> = made.iter_mut().flat_map(|made| std::mem::take(&mut made.replaced)).collect();
    let mut added: Vec<DataFile> = made.iter().flat_map(|made| made.added.iter().cloned()).collect();
    while !made.is_empty() {
        #[cfg(test)]
        crate::stops::here("merges put in the table", &table.store().url);
        let err = match table.replace(&replaced, &added).await {
            Ok(outcome) => return Some((outcome, made)),
            Err(err) => err,
        };
        let Some(taken) = err.downcast_ref::<Taken>().filter(|taken| made.iter().any(|made| made.tried.lost(taken))) else {
            failed(made, err);
            break;
        };
        let (lost, left): (Vec<Made>, Vec<Made>) = made.into_iter().partition(|made| made.tried.lost(taken));
        replaced.retain(|(manifest, _)| !lost.iter().any(|lost| lost.tried.manifests.contains(&manifest.path)));
        added = left.iter().flat_map(|made| made.added.iter().cloned()).collect();
        made = left;
        failed(lost, err);
    }
    None
}

/// What the log says of a merge that failed: what it was, what it did not
/// do, how many times running, when it is tried next, and what the
/// failure was. After [`ALIKE_PLAIN`] failures in the same way it says
/// that waiting will not mend it. Of a merge one of whose commits another
/// writer took meanwhile ([`Taken`]) it does not say that
/// it is tried again: that merge is not made again as it was, and what
/// is left of its commits is planned with what is beside it after the
/// wait. Several merges go to the table in one change, and each of them
/// that lost a commit is told so, whichever the table missed first.
fn said_of(tried: &Tried, did: &str, failed: &Failed, wait: Duration, err: &anyhow::Error) -> String {
    let Tried { what, manifests, files, rows, first, .. } = tried;
    let of = format!("{files} files of {} commits, {rows} rows, the first {first}", manifests.len());
    let (times, wait) = (failed.failures, wait.as_secs_f64());
    if err.downcast_ref::<Taken>().is_some_and(|taken| tried.lost(taken)) {
        let times = if times == 1 { String::new() } else { format!(", {times} times running") };
        return format!(
            "{what} {did}{times}: another writer has taken a commit of it out of the table, so it is not made again as it was. Its other commits are planned again in {wait:.1} s, with what is beside them then; the table's other merges go on ({of}): {err:#}"
        );
    }
    if err.is::<crate::iceberg::NotKnown>() {
        return format!("{what} {did}, as far as can be told, and is not made again as it was. What is left to merge is planned from what the table holds now, in {wait:.1} s; the table's other merges go on ({of}): {err:#}");
    }
    if failed.alike >= ALIKE_PLAIN {
        let most = AFTER_FAILURES_MOST.as_secs();
        return format!(
            "{what} {did}, {times} times running and the last {} in the same way ({}): it will not go through until what it fails for is mended. It is tried again in {wait:.1} s, and every {most} s at the most; the table's other merges go on ({of}): {err:#}",
            failed.alike, failed.way
        );
    }
    let times = if times == 1 { "for the first time".to_owned() } else { format!("{times} times running") };
    format!("{what} {did}, {times}, and is tried again in {wait:.1} s; the table's other merges go on ({of}): {err:#}")
}

/// The line of the log for a merge that failed and that its merger does
/// not make again, and `why`, as it stands when the merge is settled: a
/// compactor that does not keep the table, or whoever is letting the
/// table go. It says nothing of who makes the merge: a keeper plans what
/// it takes, which need not be these commits.
fn said_of_one_left(tried: &Tried, did: &str, why: &str, err: &anyhow::Error) -> String {
    let Tried { what, manifests, files, rows, first, .. } = tried;
    format!(
        "{what} {did}, and is not tried again here: {why}. Its commits are left to whoever plans them next ({files} files of {} commits, {rows} rows, the first {first}): {err:#}",
        manifests.len()
    )
}

impl Merger {
    pub(crate) fn new(mut cfg: MergeConfig, store: Store, shape: Shape, column_stats: bool, metrics: Arc<Metrics>, writer: Option<String>) -> Merger {
        // Late rows are folded where there is the means to write them
        // again, and by whoever puts the files of days long past together.
        cfg.policy.fold_late &= cfg.fold.is_some() && cfg.policy.old_target_rows > 0;
        let (done_tx, done_rx) = flume::unbounded();
        let slots = Arc::new(Semaphore::new(cfg.jobs.max(1)));
        let old_slot = Arc::new(Semaphore::new(cfg.old_jobs.max(1)));
        // Until it has looked twice the server takes every processor for
        // busy: a merge of old files more begins once it has seen otherwise.
        let cores = std::thread::available_parallelism().map_or(1.0, |n| n.get() as f64);
        #[cfg(not(test))]
        let least_for_positions = POSITIONS_BOUND_LEAST;
        #[cfg(test)]
        let least_for_positions = BOUND_LEAST_HERE.get();
        Merger { cfg, store, shape, column_stats, metrics, writer, keeps: false, stops: false, changed: false, scope: Scope::Own, rows_under_way: 0, old_rows_under_way: 0, said: Default::default(), kept: HashMap::new(), order: VecDeque::new(), held: 0, busy: HashSet::new(), old_busy: HashMap::new(), under_way: 0, old_under_way: 0, folds_under_way: 0, fold_last: false, catch_up: Default::default(), waiting_said: Default::default(), old_slot, at_work: None, cores, busy_cores: cores, looked: (Instant::now(), cpu_used()), old_need: 0, old_budget: crate::metrics::memory_bytes() / 4, old_need_all: Arc::new(AtomicU64::new(0)), needs: Default::default(), room: Default::default(), slots, done_tx, done_rx, after: HashMap::new(), failed: 0, put_off: None, retry: None, looked_again: Instant::now(), bound_for_positions: 0, least_for_positions, in_full: HashMap::new(), behind: None, without_place: Default::default(), #[cfg(test)] read_anew: 0, #[cfg(test)] told: Vec::new(), leaving: tokio::sync::watch::channel(false).0, stopping: tokio::sync::watch::channel(false).0, gone: Default::default(), looked_at: 0 }
    }

    /// Take the places for merged files being built, and for merges of old
    /// files, from what the tables of one process share, and count what
    /// its merges of old files need with theirs: so that all the tables
    /// together build no more at once, and need no more memory for it, than
    /// one table would. Before its first merge: what one under way needs
    /// stays where it was counted when it began.
    pub(crate) fn share(&mut self, places: &Places) {
        self.slots = places.jobs.clone();
        self.old_slot = places.old_jobs.clone();
        self.at_work = places.at_work.clone();
        self.old_need_all = places.old_need.clone();
        self.needs = places.need.clone();
        self.room = places.room.clone();
        self.waiting_said.set(&self.catch_up.waiting, 0);
        self.catch_up = places.catch_up.clone();
    }

    /// Tell `behind` at each plan how many of the table's rows wait for
    /// merges of old files and for folds.
    pub(crate) fn watched(&mut self, behind: Arc<Behind>) {
        self.behind = Some(behind);
    }

    /// Say whether this server keeps the table for now, as
    /// [`Table::keep_as`] answered. A server merges the commits that bear
    /// its name, so those of a server that is gone for good would stay as
    /// it left them. The keeper takes them: the commits of every writer
    /// whose last was longer ago than [`MergeConfig::left_after`] are
    /// merged as that writer would have merged them once its rows had
    /// stopped, and what the merges make bears the keeper's name. One
    /// server keeps the table at a time, so two do not make the same file;
    /// when two do, at a change of keeper or when the writer comes back,
    /// the table takes the first and refuses the second
    /// ([`Table::replace`]), whose files upkeep then finds unnamed.
    ///
    /// A compactor that does not keep its table plans nothing. What it
    /// remembers of merges that failed would then be neither tried again
    /// nor forgotten, as a plan forgets it, and one told to stop when it
    /// has nothing to do would never stop. So it owes nothing from here
    /// on: the commits of those merges are left to whoever plans them
    /// next, the table's keeper where they are among what it takes. That
    /// is so of a merge it has under way as well, which it began while it
    /// kept the table: put in the table if it goes through, and
    /// remembered by nobody here if it fails ([`Merger::fail`]). A server
    /// goes on planning its own commits whoever keeps the table, and its
    /// plans forget what they no longer take.
    pub(crate) fn keeps(&mut self, keeps: bool) {
        self.keeps = keeps;
        // Nor does it know then how much of it waits.
        if let Some(behind) = self.behind.as_ref().filter(|_| !keeps && self.scope != Scope::Own) {
            behind.gone();
        }
        if !self.owes() && !self.after.is_empty() {
            self.after.clear();
            self.said[9].set(&self.metrics.old_rows_failed, 0);
            self.gauges();
        }
    }

    /// Take the commits `scope` names from now on, with `memory` bytes
    /// for what the merges of old files under way need together. What a
    /// compactor asks: it has its machine to itself, so its merges of old
    /// files are as many as it was told and do not wait for processors
    /// to be idle, and the commits it takes are not its own alone.
    pub(crate) fn take(&mut self, scope: Scope, memory: u64) {
        self.scope = scope;
        self.old_budget = memory;
    }

    /// Whether it does, as last said.
    pub(crate) fn keeping(&self) -> bool {
        self.keeps
    }

    /// Where merges that have ended arrive.
    pub(crate) fn finished(&self) -> flume::Receiver<Finished> {
        self.done_rx.clone()
    }

    /// Keep the bytes of files just committed for the merge of their commit.
    pub(crate) fn keep(&mut self, batch: &mut [StoredFile]) {
        for file in batch {
            let Some((data, index)) = file.kept.take() else { continue };
            self.held += size_of(&data, &index);
            let url = self.store.url_for(&file.relative_path);
            self.order.push_back(url.clone());
            self.kept.insert(url, (data, index));
        }
        // Over the budget the oldest go, and their merge reads the store.
        // The budget is the server's: it is what the mergers of all its
        // tables hold together, which is what the server's figure says,
        // and the merger that adds is the one that lets go.
        // Without room for what the server holds besides none is kept.
        self.said[0].set(&self.metrics.merge_held_bytes, self.held);
        let most = if is_room(&self.room) { self.cfg.keep_bytes } else { 0 };
        while self.metrics.merge_held_bytes.load(Relaxed) > most {
            let Some(url) = self.order.pop_front() else { break };
            if let Some((data, index)) = self.kept.remove(&url) {
                self.held -= size_of(&data, &index);
                self.said[0].set(&self.metrics.merge_held_bytes, self.held);
            }
        }
    }

    /// Begin the merges the policy says are due.
    pub(crate) async fn plan(&mut self, table: &mut Table) {
        self.plan_as(table, Waiting::Wait).await;
    }

    /// Begin those and, of a table gone quiet, the merges of what the policy
    /// would have wait. Says whether any merge is under way afterwards, and
    /// nothing when the table's files could not be listed: that is to be
    /// tried again.
    pub(crate) async fn plan_quiet(&mut self, table: &mut Table) -> Option<bool> {
        self.plan_as(table, Waiting::Settle).await.then_some(self.under_way > 0)
    }

    /// Whether the table is to be planned again although nothing has come to
    /// it and no merge of it has ended: where what did not begin at the last
    /// plan for want of a place or of memory can begin now, which the merges
    /// of the server's other tables had, and where the wait of a merge that
    /// failed is over, or that of a plan that could not list the table's
    /// files. A table that takes rows is planned after each commit;
    /// one whose senders are told to send again ([`Behind`]) has none, and
    /// nothing else would lift that. The first is looked for once a second at
    /// the most.
    pub(crate) fn due_again(&mut self) -> bool {
        let now = Instant::now();
        if self.retry.is_some_and(|at| at <= now) {
            return true;
        }
        let Some(need) = self.put_off.filter(|_| now.duration_since(self.looked_again) >= AGAIN) else { return false };
        self.looked_again = now;
        self.look_at_processors(now);
        self.old_under_way < self.old_room_now() && self.has_memory_for(need)
    }

    /// The processors the server kept busy since this last looked, looked at
    /// no more than once a second.
    fn look_at_processors(&mut self, now: Instant) {
        let since = now.duration_since(self.looked.0).as_secs_f64();
        if since >= 1.0 {
            let used = cpu_used();
            self.busy_cores = (used - self.looked.1) / since;
            self.looked = (now, used);
        }
    }

    /// How many merges of old files and folds this merger may have under way
    /// now, as it last saw the processors: of a server that catches up as
    /// many as all its tables together ([`at_work_most`]).
    fn old_room_now(&self) -> usize {
        let most = at_work_most(self.cfg.old_jobs, self.cores, self.busy_cores);
        match self.scope {
            Scope::Own if self.catch_up.now() => most.min(self.catch_up.places.max(1)),
            Scope::Own => old_room(self.cfg.old_jobs, self.cores, self.busy_cores).min(most),
            Scope::Old | Scope::All => self.cfg.old_jobs.max(1),
        }
    }

    /// Whether there is memory for a merge of old files or a fold that needs
    /// `need` beside those under way ([`fits`]), as it is now: another table
    /// may take it before a merge of this one does ([`Memory::taken`]).
    fn has_memory_for(&self, need: u64) -> bool {
        fits(self.old_need_all.load(Relaxed), need, self.old_budget)
    }

    /// Whether merges have put files in the table since this was last
    /// asked. What a fold or a merge of old files leaves in a table at rest
    /// may be more to put together: a table looked at once it was quiet is
    /// looked at again after them.
    pub(crate) fn changed(&mut self) -> bool {
        std::mem::take(&mut self.changed)
    }

    /// The manifests the merges under way are reading.
    pub(crate) fn reading(&self) -> HashSet<String> {
        self.busy.clone()
    }

    /// The folds under way, for a test.
    #[cfg(test)]
    pub(crate) fn folds_under_way(&self) -> usize {
        self.folds_under_way
    }

    /// Whether no merge is under way.
    pub(crate) fn idle(&self) -> bool {
        self.under_way == 0
    }

    /// A merge failed, or the table did not take its files. Its sources
    /// are free again, and without a wait the next plan takes them: a
    /// store that refuses at once what it is asked, as one whose
    /// credentials have run out does, is then asked for the same merge
    /// several times a second, and a merge that cannot go through at all
    /// reads its sources over and over. So its commits are kept out of
    /// the plans for a while ([`Merger::held_out`]): half a second after
    /// it first fails, twice as long after each time more, five minutes
    /// at the most. The wait is the merge's own. The rest of the table is
    /// planned as it was, so one merge that fails holds up no other.
    ///
    /// A merge is the same merge again when it takes any commit of one
    /// that failed, whatever else it takes: a group that a new commit
    /// joins does not begin again from nothing. What is remembered of a
    /// commit goes when a merge of it goes through, and when the table no
    /// longer names it.
    fn fail(&mut self, tried: &Tried, did: &str, err: &anyhow::Error) {
        let way = way_of(err);
        let before = tried.manifests.iter().filter_map(|path| self.after.get(path)).max_by_key(|failed| failed.failures);
        let failures = before.map_or(0, |failed| failed.failures).saturating_add(1);
        let alike = match before {
            Some(failed) if failed.way == way => failed.alike.saturating_add(1),
            _ => 1,
        };
        // A disk that is too full is looked at again in as long as any merge
        // waits at the most, and told of once.
        let crowded = err.is::<Crowded>();
        let wait = if crowded { CROWDED } else { wait_after(failures) };
        self.failed += 1;
        let failed = Failed { merge: self.failed, failures, alike, way, old_rows: 0, not_before: Instant::now() + wait, what: tried.what, first: tried.first.clone() };
        // A merge begun while this merger kept the table may be settled
        // when it no longer keeps it. Where the merger plans no commits
        // of its own, the merge is then not tried again here and is owed
        // by nobody here ([`Merger::keeps`]). Nor is a merge tried again
        // by a merger that is letting the table go ([`Merger::leave`]),
        // which begins nothing more: a server that closes the table, or a
        // compactor whose table is another's now. Nor by a compactor that
        // is stopping ([`Merger::stop`]), which finishes what it has
        // under way with the table still its own to keep. Those are
        // remembered all the same, for what is said of the table as it
        // is let go or as the compactor goes.
        let owed = self.owes();
        let leaving = *self.leaving.borrow();
        let said = match (owed, leaving, self.stops, self.scope) {
            (true, false, false, _) => said_of(tried, did, &failed, wait, err),
            (false, ..) => said_of_one_left(tried, did, "this compactor does not keep the table now and plans nothing of it", err),
            (true, true, _, Scope::Own) => said_of_one_left(tried, did, "the table is being closed here", err),
            (true, true, _, _) => said_of_one_left(tried, did, "this compactor is handing the table over and begins nothing more of it", err),
            (true, false, true, _) => said_of_one_left(tried, did, "this compactor is stopping and begins nothing more", err),
        };
        // A refusal for one word's positions that has failed
        // ([`Merger::hold`]): what was reckoned for its merge, as it is
        // given by hand, which no other line says once a table is at the
        // least it is held to and none says under a bound given below it.
        let said = match err.downcast_ref::<PastPositions>().and_then(PastPositions::bound) {
            Some(bound) => format!("{said}. `--merge-max-file-gib {}` ({bound} bytes) was reckoned for this merge, under the least a table's bound is lowered to by itself: given that or less by hand, these commits are planned within it, and a file of half as much or more is left as it is", bound as f64 / (1u64 << 30) as f64),
            None => said,
        };
        if !(crowded && alike > 1) {
            eprintln!("{said}");
            #[cfg(test)]
            self.told.push(said);
        }
        if owed {
            for (path, old_rows) in tried.manifests.iter().zip(&tried.old_rows) {
                self.after.insert(path.clone(), Failed { old_rows: *old_rows, ..failed.clone() });
            }
        }
    }

    /// Whether `err` is a merge's refusal for what one word's positions
    /// would come to in its file ([`PastPositions`]) that is answered here,
    /// and is then no failure: the merges of this table are held to fewer
    /// stored bytes from here on, as `--merge-max-file-gib` holds them, by
    /// what the refusal reckoned ([`PastPositions::bound`]) and to
    /// [`POSITIONS_BOUND_LEAST`] at the least ([`lowered`]). The plan that
    /// follows takes the merge's commits again within that, and everything
    /// else is the policy's as it stands: a merge stops short of the
    /// bound, and a file of half of it or more is as large as a file gets.
    ///
    /// The bound is this process's. Started again, the merger plans by
    /// what it was told, and the first merge that takes files left as they
    /// are for this bound alone is refused before its work, which reads
    /// their footers and their indexes' directories (an index of 4 MiB or
    /// less whole) and no row, and the bound is found again. What was
    /// gathered under it is not: see [`POSITIONS_BOUND_LEAST`].
    ///
    /// A refusal that lowers nothing is answered too where its merge's
    /// sources come to more stored bytes than the bound in force: it was
    /// planned before the bound came to where it stands, as one of several
    /// merges begun together is whose refusal comes after another's. It
    /// is no failure either, and the plan that follows takes its commits
    /// within the bound. No plan makes a merge whose sources pass the
    /// bound it is given: a commit whose files pass it together waits for
    /// no merge ([`Policy::waits`]), and a run of commits is cut where one
    /// more would take it past ([`crate::merge::plan`]). That is said of
    /// merges; a fold, which writes rows anew, never raises this refusal.
    /// So a merge refused twice was planned within the bound the second
    /// time, and then lowers it or has failed: the refusals answered here
    /// end.
    ///
    /// Every other is a failure like any other, with its wait: one that
    /// does not say what its merge's sources came to, and one of a merge
    /// within the bound that lowers nothing, which is one met at the least
    /// a table is held to or under a bound given by hand below that. The
    /// line of such a failure says what was reckoned for its merge
    /// ([`Merger::fail`]).
    fn hold(&mut self, tried: &Tried, err: &anyhow::Error) -> bool {
        let Some(past) = err.downcast_ref::<PastPositions>() else { return false };
        let Some(reckoned) = past.bound() else { return false };
        let was = self.cfg.policy.max_file_bytes;
        let Tried { what, manifests, files, rows, first, .. } = tried;
        let said = if let Some(bound) = lowered(reckoned, was, self.least_for_positions) {
            self.cfg.policy.max_file_bytes = bound;
            self.bound_for_positions = bound;
            self.said[7].set(&self.metrics.merge_tables_bound_for_positions, 1);
            self.said[8].set(&self.metrics.merge_bound_for_positions_bytes, bound);
            let before = if was == 0 { "no bound".to_owned() } else { format!("{was}") };
            let least = if bound > reckoned { format!(" That is the least a table is held to for this, where {reckoned} were reckoned: a merge refused within it has failed, as any other that fails.") } else { String::new() };
            format!(
                "{what} is not made ({files} files of {} commits, {rows} rows, the first {first}): {past}. The merged files of this table have sources of {bound} stored bytes at the most from here on ({before} until now), as `--merge-max-file-gib {}` would hold them, and these commits are planned again within that.{least} A file of half as much or more is left as it is, for good once its commit is gathered. Started again, this finds the bound again at the first such merge, which is refused before a row is read",
                manifests.len(),
                bound as f64 / (1u64 << 30) as f64
            )
        } else if past.bytes > was {
            format!("{what} is not made ({files} files of {} commits, {rows} rows, the first {first}): {past}. It was planned before the merged files of this table were held to sources of {was} stored bytes at the most, and its commits are planned again within that", manifests.len())
        } else {
            return false;
        };
        self.metrics.merges_refused_for_positions.fetch_add(1, Relaxed);
        eprintln!("{said}");
        #[cfg(test)]
        self.told.push(said);
        true
    }

    /// Whether a fold was refused for what its rows are with every value
    /// written out. One of several commits is planned again as folds of no
    /// more of them than there is room for ([`Merger::fitting`]), of one each
    /// where all of them were reckoned to have it; and one of a single commit
    /// is not made: its rows stay in the files they are in.
    fn leave_long(&mut self, task: &Task, err: &anyhow::Error) -> bool {
        let Some(long) = err.downcast_ref::<TooLong>() else { return false };
        let fitted = long.in_full.iter().map(|(_, bytes)| bytes).sum::<u64>() <= self.fold_room();
        let by_path: HashMap<&str, u64> = long.in_full.iter().map(|(path, bytes)| (path.as_str(), *bytes)).collect();
        for (manifest, files) in &task.manifests {
            let bytes = files.iter().map(|file| by_path.get(file.path.as_str()).copied().unwrap_or(0)).sum();
            let bytes = if fitted { self.fold_room() } else { bytes };
            self.in_full.insert(manifest.path.clone(), if task.manifests.len() == 1 { u64::MAX } else { bytes });
        }
        if task.manifests.len() == 1 {
            let Tried { files, rows, first, .. } = Tried::of(task);
            self.metrics.folds_left.fetch_add(1, Relaxed);
            self.metrics.fold_rows_left.fetch_add(rows, Relaxed);
            let said = format!("{rows} late rows are not folded into their days ({files} files, the first {first}): {err}. They stay in the files they are in, which a question about any of their days opens. Give this process more room, on a disk that has it, and start it again to have them folded");
            eprintln!("{said}");
            #[cfg(test)]
            self.told.push(said);
        }
        true
    }

    /// What the rows of one fold may be in full.
    fn fold_room(&self) -> u64 {
        self.cfg.fold.as_ref().map_or(u64::MAX, |fold| fold.room.full())
    }

    /// A fold as the folds to make of it: of no more commits each than come
    /// to what there is room for, of those it is known of what they come to.
    fn fitting(&self, task: Task) -> Vec<Task> {
        let most = self.fold_room();
        if !task.fold || !task.manifests.iter().any(|(manifest, _)| self.in_full.contains_key(&manifest.path)) {
            return vec![task];
        }
        let (mut folds, mut held) = (vec![Vec::new()], 0u64);
        for (manifest, files) in task.manifests {
            let bytes = self.in_full.get(&manifest.path).copied().unwrap_or(0);
            held = held.saturating_add(bytes);
            if held > most && !folds[folds.len() - 1].is_empty() {
                folds.push(Vec::new());
                held = bytes;
            }
            folds.last_mut().unwrap().push((manifest, files));
        }
        folds.into_iter().map(fold_of).collect()
    }

    /// The stored bytes the merges of this table are held to for one
    /// word's positions ([`Merger::hold`]), where they are.
    pub(crate) fn bound_for_positions(&self) -> Option<u64> {
        (self.bound_for_positions > 0).then_some(self.bound_for_positions)
    }

    /// Whether a merge of this merger's that fails is its own to make
    /// again: where it keeps the table, and where the commits it merges
    /// are its own whoever keeps the table.
    fn owes(&self) -> bool {
        self.keeps || self.scope == Scope::Own
    }

    /// The commits no merge may take now: those a merge is reading, those of
    /// a merge that failed whose wait is not over, and those whose rows are
    /// more in full than a fold has room for ([`Merger::leave_long`]).
    fn held_out(&self) -> HashSet<String> {
        let now = Instant::now();
        let mut held = self.busy.clone();
        held.extend(self.after.iter().filter(|(_, failed)| failed.not_before > now).map(|(path, _)| path.clone()));
        held.extend(self.in_full.iter().filter(|(_, bytes)| **bytes == u64::MAX).map(|(path, _)| path.clone()));
        held
    }

    /// The merges that failed and have not gone through since, in the
    /// order they last failed: those that still wait, and those whose wait
    /// is over and that the next plan takes up again.
    pub(crate) fn owed(&self) -> Vec<Owed> {
        let mut merges: std::collections::BTreeMap<u64, Owed> = std::collections::BTreeMap::new();
        for failed in self.after.values() {
            let Failed { merge, failures, alike, way, what, first, .. } = failed;
            merges.entry(*merge).or_insert_with(|| Owed { what, first: first.clone(), commits: 0, failures: *failures, alike: *alike, way: way.clone() }).commits += 1;
        }
        merges.into_values().collect()
    }

    /// The merges that failed and still wait: not begun again, and not
    /// yet to be.
    pub(crate) fn waiting_after(&self) -> u64 {
        if self.after.is_empty() {
            return 0;
        }
        let now = Instant::now();
        let merges: HashSet<u64> = self.after.iter().filter(|(path, failed)| failed.not_before > now && !self.busy.contains(*path)).map(|(_, failed)| failed.merge).collect();
        merges.len() as u64
    }

    /// Whether what the merges under way will have made can still be put in
    /// the table, by the version of it that `table` holds. The table takes a
    /// merge's files for all of its commits or not at all
    /// ([`Table::replace`]), so one of which another writer has taken a
    /// commit out of the table has nothing more to do: it is let go of
    /// ([`Overtaken`]). Every other goes on, however much newer the version
    /// is. Neither the store nor the catalog is asked anything for this.
    ///
    /// A version older than one already looked at says nothing: a commit it
    /// does not name may have come after it. `table` holds one where its
    /// catalog is read from a copy that is behind what was written. A commit
    /// that has gone from a version is in none of those after it, so what the
    /// newest said stands meanwhile, of the merges it was said of. Once those
    /// have ended it is forgotten, whatever the version: a table that is back
    /// at one that names the commit still, as after its catalog was put back,
    /// may plan a merge of it again, which would end as it begins, be planned
    /// again without a wait, and so on.
    fn look_at_those_under_way(&mut self, table: &Table) {
        let busy = &self.busy;
        self.gone.send_if_modified(|said| {
            said.retain(|path| busy.contains(path));
            false
        });
        if table.version() < self.looked_at {
            return;
        }
        self.looked_at = table.version();
        if self.busy.is_empty() {
            return;
        }
        let mut gone = self.busy.clone();
        for manifest in table.manifests() {
            gone.remove(&manifest.path);
        }
        self.gone.send_if_modified(|said| {
            let more = !gone.is_subset(said);
            *said = gone;
            more
        });
    }

    /// How long the merge that failed and waits the longest waits yet.
    pub(crate) fn waits(&self) -> Duration {
        let now = Instant::now();
        self.after.iter().filter(|(path, _)| !self.busy.contains(*path)).map(|(_, failed)| failed.not_before.saturating_duration_since(now)).max().unwrap_or(Duration::ZERO)
    }

    /// The merges that failed and have not gone through since: how many
    /// times running each has failed, and how many of the last in the
    /// same way.
    #[cfg(test)]
    pub(crate) fn failing(&self) -> Vec<(u32, u32)> {
        let mut merges: Vec<(u64, u32, u32)> = self.after.values().map(|failed| (failed.merge, failed.failures, failed.alike)).collect();
        merges.sort();
        merges.dedup();
        merges.into_iter().map(|(_, failures, alike)| (failures, alike)).collect()
    }

    /// The commits of the table that none of its merges takes again, for
    /// [`crate::upkeep::gather`]: see [`crate::merge::settled`]. A server
    /// among others puts the old files of its own commits together and so
    /// does each of the others, so what is settled is looked for among each
    /// writer's commits by themselves, as each plans them.
    pub(crate) fn settled(&self, commits: &[Commit]) -> Vec<ManifestRef> {
        let newest = newest_ns(commits);
        if self.scope != Scope::Own || self.writer.is_none() || self.cfg.policy.old_target_rows == 0 {
            return settled(commits.to_vec(), &self.cfg.policy, newest, &self.busy);
        }
        let gathered = |path: &str| crate::iceberg::is_gathered(path);
        let writer = |path: &str| crate::iceberg::manifest_writer(path).map(str::to_owned);
        let mut writers: Vec<Option<String>> = commits.iter().filter(|(manifest, _)| !gathered(&manifest.path)).map(|(manifest, _)| writer(&manifest.path)).collect();
        writers.sort();
        writers.dedup();
        let mut all = Vec::new();
        for of in writers {
            let theirs: Vec<Commit> = commits.iter().filter(|(manifest, _)| gathered(&manifest.path) || writer(&manifest.path) == of).cloned().collect();
            all.extend(settled(theirs, &self.cfg.policy, newest, &self.busy));
        }
        all
    }

    /// Whether the table's files could be listed, and no merge that failed
    /// is being waited after: one that is, is not in this plan.
    ///
    /// None begins once the server was told to stop ([`Metrics::leaving`]):
    /// the stop would wait for it, and the commits it would take are in the
    /// table as they are and planned again at the next start.
    async fn plan_as(&mut self, table: &mut Table, waiting: Waiting) -> bool {
        if self.metrics.leaving.load(Relaxed) {
            return false;
        }
        let listed = match table.list_files().await {
            Ok(listed) => listed,
            Err(err) => {
                eprintln!("the table's files could not be listed, so no merge begins: {err:#}");
                self.retry = Some(Instant::now() + UNLISTED);
                return false;
            }
        };
        let commits: Vec<Commit> = table.manifests().iter().cloned().zip(listed).collect();
        self.look_at_those_under_way(table);
        // What the table no longer names waits for nothing.
        if !self.after.is_empty() || !self.in_full.is_empty() {
            let named: HashSet<&str> = commits.iter().map(|(manifest, _)| manifest.path.as_str()).collect();
            self.after.retain(|path, _| named.contains(path.as_str()));
            self.in_full.retain(|path, _| named.contains(path.as_str()));
        }
        // What is old is old beside the table's newest row, whoever wrote it.
        let newest = newest_ns(&commits);
        let now = Instant::now();
        self.look_at_processors(now);
        let catches_up = self.scope == Scope::Own && self.catch_up.now();
        let room = self.old_room_now();
        if let Some(at_work) = self.at_work.as_ref().filter(|_| self.scope == Scope::Own) {
            at_work.hold_to(at_work_most(self.cfg.old_jobs, self.cores, self.busy_cores));
        }
        // Those begun before this plan that have no place yet. What this
        // plan begins has not had the time to take one that is free.
        let without_place = self.without_place.load(Relaxed);
        let (mut old_rows_waiting, mut left_rows_waiting) = (0u64, 0u64);
        // This server's commits, and then those of the writers that have
        // left, where it keeps the table. No more rows are coming to
        // those, so nothing of theirs waits for more.
        let now_ms = crate::metrics::unix_ms() as i64;
        let left = match (self.keeps, self.cfg.left_after, self.writer.as_deref()) {
            (true, Some(after), Some(me)) => left_writers(&commits, me, now_ms, after.as_millis() as i64),
            _ => Vec::new(),
        };
        self.said[1].set(&self.metrics.left_writers, left.len() as u64);
        // A compactor plans every writer's commits as one, so the old
        // files it puts together are neighbours in time whoever wrote
        // them. Beside servers that merge their own fresh commits it takes
        // of that plan the merges of old files only, and of a writer that
        // has left the others: that writer's old files were in the plan.
        let own = match self.scope {
            Scope::Own => self.writer.clone(),
            Scope::Old | Scope::All => None,
        };
        // Late rows are folded where the table has enough of them a day,
        // whoever wrote them; in another its files of late rows are merged
        // with one another as they are where nothing is folded.
        let mut policy = self.cfg.policy;
        policy.fold_late &= self.cfg.fold.as_ref().is_some_and(|fold| late_rows_a_day(&commits) >= fold.day_rows);
        let mut plans = vec![(own, waiting, false, false)];
        if self.scope != Scope::All {
            plans.extend(left.iter().map(|writer| (Some(writer.clone()), Waiting::Settle, true, true)));
        }
        // What such a compactor wrote itself is its own to put together,
        // as a server's commits are the server's: the files a fold made,
        // which no server plans. Few come, a fold's at a time, so what
        // waits is put together as a quiet table's is.
        if let (Scope::Old, Some(me)) = (self.scope, self.writer.as_ref()) {
            if !left.contains(me) {
                plans.push((Some(me.clone()), Waiting::Settle, true, false));
            }
        }
        // The commits this plan makes merges of, begun or still without
        // their place.
        let mut wanted: HashSet<String> = HashSet::new();
        // Those of them that did not begin, and the least that one of those
        // merges needs.
        let mut not_begun: HashSet<String> = HashSet::new();
        self.put_off = None;
        let first = plans[0].0.clone();
        for (writer, waiting, rest, left) in plans {
            // A merge that failed is not made again before its wait is
            // over: until then its commits are kept out of the plan as
            // those being read are, and the table's other merges go on.
            let held = self.held_out();
            let tasks = plan_but(of_writer(commits.clone(), writer.as_deref()), &policy, waiting, newest, now_ms, &held);
            let mut tasks: VecDeque<Task> = tasks.into_iter().flat_map(|task| self.fitting(task)).collect();
            // Whether what memory there is is kept for the one that was to
            // be next.
            let mut kept = false;
            while !tasks.is_empty() {
                let next = if catches_up { self.next_of(&tasks) } else { None };
                let task = tasks.remove(next.unwrap_or(0)).expect("a task of the plan");
                // Of the plan of every writer's commits such a compactor
                // takes the merges of old files, and of one writer's the
                // others.
                if self.scope == Scope::Old && task.old == rest {
                    continue;
                }
                if !self.after.is_empty() {
                    wanted.extend(task.manifests.iter().map(|(manifest, _)| manifest.path.clone()));
                }
                // A merge of old files for which there is no room now
                // begins at a plan that follows the end of one. The first
                // has room whatever it needs; another, while they need
                // together no more memory than they are given. One that has
                // it has taken it by that, before another table looks.
                let need = if task.old { need_of(&task) } else { 0 };
                let memory = match task.old && self.old_under_way < room && !kept {
                    true => Memory::taken(&self.old_need_all, need, self.old_budget),
                    false => None,
                };
                if task.old && memory.is_none() {
                    // While other tables' merges need memory that is theirs to
                    // give back, and none is kept for it here.
                    if !kept {
                        kept = next.is_some() && self.old_need_all.load(Relaxed) == self.old_need;
                        self.put_off = Some(self.put_off.filter(|_| !kept).map_or(need, |least| least.min(need)));
                    }
                    old_rows_waiting += rows_of(&task);
                    left_rows_waiting += if left { rows_of(&task) } else { 0 };
                    if !self.after.is_empty() {
                        not_begun.extend(task.manifests.iter().map(|(manifest, _)| manifest.path.clone()));
                    }
                    continue;
                }
                #[cfg(test)]
                if task.old {
                    crate::stops::here("let through", &self.store.url);
                }
                if left {
                    self.metrics.left_merges.fetch_add(1, Relaxed);
                }
                self.start(task, memory);
            }
        }
        self.said[2].set(&self.metrics.old_rows_waiting, old_rows_waiting);
        // Those of merges that failed are not among what more places would
        // help: they have their waits.
        self.waiting_said.set(&self.catch_up.waiting, old_rows_waiting + without_place);
        self.catch_up.look(&self.metrics);
        // A merge that failed is owed for as long as a plan makes a merge
        // of its commits. Of what is left of one whose wait was over
        // before this plan, and which no plan takes any more, nothing
        // waits and nothing is owed: its other commits went to another
        // writer, or what has come since has them planned otherwise or
        // not at all. Where the table is also planned as one gone quiet,
        // what that plan would take is still owed: forgotten here it was
        // begun as new by every quiet plan, with no wait to speak of and
        // its failures never counted on. Looking costs a second plan of
        // the writer's commits, at each plan for as long as an entry is
        // kept this way.
        let passed = |after: &HashMap<String, Failed>, wanted: &HashSet<String>, busy: &HashSet<String>| {
            after.iter().any(|(path, failed)| failed.not_before <= now && !wanted.contains(path) && !busy.contains(path))
        };
        if passed(&self.after, &wanted, &self.busy) {
            if self.cfg.quiet.is_some() && waiting == Waiting::Wait {
                let held = self.held_out();
                for task in plan_but(of_writer(commits.clone(), first.as_deref()), &policy, Waiting::Settle, newest, now_ms, &held) {
                    if self.scope != Scope::Old || task.old {
                        wanted.extend(task.manifests.iter().map(|(manifest, _)| manifest.path.clone()));
                    }
                }
            }
            let busy = &self.busy;
            self.after.retain(|path, failed| failed.not_before > now || wanted.contains(path) || busy.contains(path));
        }
        self.looked_again = now;
        self.retry = self.after.iter().filter(|(path, failed)| failed.not_before > now && !self.busy.contains(*path)).map(|(_, failed)| failed.not_before).min();
        // What failed waits until it has gone through, whether it waits to be
        // tried again, is due or is being tried: what is under way then is
        // among it, and has no wait for a place beside.
        let is_left = |path: &String| !left.is_empty() && crate::iceberg::manifest_writer(path).is_some_and(|writer| left.iter().any(|gone| gone == writer));
        let (mut failed, mut left_failed, mut rows) = (0u64, 0u64, Rows { owed: old_rows_waiting, own_owed: old_rows_waiting - left_rows_waiting, ..Rows::default() });
        for (path, was) in self.after.iter().filter(|(path, was)| was.old_rows > 0 && !not_begun.contains(*path)) {
            failed += was.old_rows;
            left_failed += if is_left(path) { was.old_rows } else { 0 };
        }
        let idle = self.after.iter().filter(|(path, _)| !not_begun.contains(*path) && !self.old_busy.contains_key(*path)).map(|(path, was)| (path, was.old_rows));
        for (path, of) in idle.chain(self.old_busy.iter().map(|(path, of)| (path, *of))) {
            rows.owed += of;
            rows.own_owed += if is_left(path) { 0 } else { of };
        }
        rows.waiting = old_rows_waiting + without_place + failed;
        rows.failed = failed;
        // Those without their place may be of what another writer left.
        rows.own_waiting = (rows.waiting - left_rows_waiting - left_failed).min(rows.own_owed);
        self.said[9].set(&self.metrics.old_rows_failed, failed);
        if let Some(said) = self.behind.as_ref().and_then(|behind| behind.look_at(rows, now)) {
            self.say(said);
        }
        // Names whose bytes merges have taken are of no more use.
        if self.order.len() > 2 * self.kept.len() + 1024 {
            let kept = &self.kept;
            self.order.retain(|url| kept.contains_key(url));
        }
        self.gauges();
        self.said[0].set(&self.metrics.merge_held_bytes, self.held);
        self.waits().is_zero()
    }

    /// The merges under way, those behind ingest apart from those of old
    /// files: a load is merged when the first are done.
    fn gauges(&self) {
        self.said[3].set(&self.metrics.merges_in_flight, (self.under_way - self.old_under_way) as u64);
        self.said[4].set(&self.metrics.old_merges_in_flight, self.old_under_way as u64);
        self.said[5].set(&self.metrics.merge_rows_under_way, self.rows_under_way);
        self.said[6].set(&self.metrics.merges_waiting_after_failure, self.waiting_after());
    }

    /// Which of a plan's tasks begins next while the server catches up
    /// ([`CatchUp`]), where it is not the first of them. A plan has its
    /// merges of old files before its folds, and there are always more of
    /// them while the server is behind: with every place theirs no fold
    /// began for as long as rows came. So of the two kinds, where both
    /// have work, one that has nothing under way is next, and where neither
    /// has, the one that was not begun last: with several places each kind
    /// has one at the least, and with one place they take turns.
    fn next_of(&self, tasks: &VecDeque<Task>) -> Option<usize> {
        let fold = match (self.old_under_way - self.folds_under_way, self.folds_under_way) {
            (0, 0) => !self.fold_last,
            (_, 0) => true,
            (0, _) => false,
            _ => return None,
        };
        let first = |fold: bool| tasks.iter().position(|task| task.old && task.fold == fold);
        first(!fold).and(first(fold))
    }

    /// Begin the merge `task`, and where it is one of old files or a fold
    /// with the memory it was let have.
    fn start(&mut self, task: Task, memory: Option<Memory>) {
        for (manifest, _) in &task.manifests {
            self.busy.insert(manifest.path.clone());
        }
        let mut bytes = 0u64;
        let outputs: Vec<Vec<MergeSource>> = task
            .outputs
            .iter()
            .map(|files| {
                files
                    .iter()
                    .map(|file| {
                        let kept = self.kept.remove(&file.path);
                        if let Some((data, index)) = &kept {
                            bytes += size_of(data, index);
                        }
                        MergeSource { file: file.clone(), kept }
                    })
                    .collect()
            })
            .collect();
        self.under_way += 1;
        self.old_under_way += usize::from(task.old);
        self.rows_under_way += rows_of(&task);
        if task.old {
            self.folds_under_way += usize::from(task.fold);
            self.fold_last = task.fold;
            self.old_rows_under_way += rows_of(&task);
            self.old_busy.extend(task.manifests.iter().map(|(manifest, files)| (manifest.path.clone(), files.iter().map(|file| file.rows).sum::<u64>())));
        }
        self.old_need += memory.as_ref().map_or(0, |memory| memory.bytes);
        let memory = memory.map(Arc::new);
        // A merge of old files has begun, and each file it makes waits for
        // a place: where the tables of a process share the places, a merge
        // begun in every table is not a merge at work in every table. One of
        // commits whose last merge failed waits with those, until it has gone
        // through.
        let waits = task.old && !task.manifests.iter().any(|(manifest, _)| self.after.contains_key(&manifest.path));
        let waiting: Vec<Option<NoPlace>> =
            outputs.iter().map(|sources| waits.then(|| NoPlace::new(&self.metrics, &self.without_place, sources.iter().map(|source| source.file.rows).sum()))).collect();
        let (store, shape, column_stats, fetches) = (self.store.clone(), self.shape, self.column_stats, self.cfg.fetches.max(1));
        let (slots, done) = (if task.old { self.old_slot.clone() } else { self.slots.clone() }, self.done_tx.clone());
        let at_work = self.at_work.clone().filter(|_| task.old);
        let (leaving, stopping, old, needed) = (self.leaving.subscribe(), self.stopping.subscribe(), task.old, self.old_need_all.clone());
        let (mut gone, commits) = (self.gone.subscribe(), task.manifests.iter().map(|(manifest, _)| manifest.path.clone()).collect::<Vec<_>>());
        // What each file it makes needs, counted while it is made.
        let need: Vec<u64> = task.outputs.iter().map(|files| if task.fold { (crate::metrics::memory_bytes() / 7).min(2 << 30) } else { need_of_file(files) }).collect();
        let (needs, metrics, room) = (self.needs.clone(), self.metrics.clone(), self.room.clone());
        // A fold writes its sources' rows again, and what it makes is as
        // many files as their days ask for.
        let fold = if task.fold { self.cfg.fold.clone() } else { None };
        // The work on each file holds the memory the merge was let have, and
        // one of `there`, for as long as a thread of it is there.
        let (held, (there, mut ended)) = (memory.clone(), tokio::sync::mpsc::channel::<()>(1));
        self.cfg.runtime.spawn(async move {
            let merged = try_join_all(outputs.into_iter().zip(waiting).zip(need).map(move |((sources, waiting), need)| {
                let (needs, metrics, room, there) = (needs.clone(), metrics.clone(), room.clone(), there.clone());
                let (store, slots, mut leaving, mut stopping, fold, needed) = (store.clone(), slots.clone(), leaving.clone(), stopping.clone(), fold.clone(), needed.clone());
                let (at_work, memory) = (at_work.clone(), held.clone());
                async move {
                    // Its turn among those of all the tables, and its place.
                    let place = async {
                        let turn = match at_work {
                            Some(at_work) => Some(at_work.one().await?),
                            None => None,
                        };
                        anyhow::Ok((turn, slots.acquire_owned().await?))
                    };
                    // A place that is free is taken, leaving or not.
                    let _slot = tokio::select! {
                        biased;
                        slot = place => slot?,
                        _ = leaving.wait_for(|leaving| *leaving) => return Err(anyhow::Error::new(Left)),
                        _ = stopping.wait_for(|stopping| *stopping), if old => return Err(anyhow::Error::new(Stopped)),
                    };
                    drop(waiting);
                    // Counted, it has the batches leave it what it needs,
                    // and it begins when they have. The work holds that, and
                    // the memory the merge was let have with it: a merge that
                    // is let go of has both until its threads have ended. By
                    // `there`, which goes last, it is known that they have,
                    // and that all it held is given back.
                    let work = Work::new().holding(there).holding(Need::of(&needs, &metrics, need)).holding(memory);
                    tokio::select! {
                        biased;
                        _ = room_in(&room) => {}
                        _ = leaving.wait_for(|leaving| *leaving) => return Err(anyhow::Error::new(Left)),
                        _ = stopping.wait_for(|stopping| *stopping), if old => return Err(anyhow::Error::new(Stopped)),
                    }
                    let merge = async {
                        match fold {
                            Some(how) => crate::fold::fold_files(&store, sources, shape, column_stats, &how, &metrics).await,
                            None => merge_within(&store, sources, shape, column_stats, fetches).await,
                        }
                    };
                    let merge = work.whole(merge);
                    if !old {
                        return merge.await;
                    }
                    // What the merges of old files need together is on
                    // the task of each: one that is made again in larger
                    // parts counts there what more it holds.
                    let merge = crate::merge::NEEDED.scope(needed, merge);
                    // Work on old files is not waited for by a table that
                    // is being closed. It is ended where it is: let go of
                    // here, and with it what it was sending, which is
                    // then given up in the store ([`crate::sink::Upload`]).
                    tokio::select! {
                        biased;
                        merged = merge => merged,
                        _ = stopping.wait_for(|stopping| *stopping) => Err(anyhow::Error::new(Stopped)),
                    }
                }
            }));
            let merged = tokio::select! {
                biased;
                merged = merged => merged.map(|files| files.into_iter().flatten().collect::<Vec<Merged>>()),
                // Let go of here, whatever it was at. It is under way until
                // the last of its threads has ended: what it holds is counted
                // for as long, the bytes kept for it among it.
                Ok(_) = gone.wait_for(|gone| commits.iter().any(|commit| gone.contains(commit))) => Err(anyhow::Error::new(Overtaken)),
            };
            if merged.as_ref().is_err_and(|err| err.is::<Overtaken>()) {
                ended.recv().await;
            }
            // What it was let have goes with it, and is given back where its
            // end is seen to; or here, where nobody is left to see to it.
            let _ = done.send((task, bytes, merged, memory));
        });
    }

    /// Put the files of the merges that have ended in their sources' place,
    /// in one snapshot. `first` is one already taken from where they arrive.
    ///
    /// Where one of them failed the table is read anew. Its commits may have
    /// been merged by another writer since, which took this one for gone
    /// ([`Merger::keeps`]), and their files have left the store. The rows of
    /// a merge that failed wait until it goes through or the table names its
    /// commits no longer, and a table that takes no rows is read anew by
    /// nothing else where a catalog says who keeps it, or where nobody looks
    /// it over: this server would try the merge for good, count its rows for
    /// good, and tell the table's senders to send again for as long. It is
    /// one read for each time that merges end and one of them has failed, so
    /// no more than there are tries ([`Merger::fail`]); and none once the
    /// table is being closed or its compactor stops. Nothing is planned after
    /// that, and the end is not to wait for a store that does not answer.
    ///
    /// Then those still under way are looked at, by the version the table is
    /// at by now ([`Merger::look_at_those_under_way`]). A compactor comes here
    /// at each of its looks, with the newest version just read, whether or not
    /// a merge has ended and whether or not it keeps the table still.
    pub(crate) async fn settle(&mut self, table: &mut Table, first: Option<Finished>) {
        let finished: Vec<Finished> = first.into_iter().chain(self.done_rx.try_iter()).collect();
        let metrics = self.metrics.clone();
        // The merges whose files go to the table.
        let mut made: Vec<Made> = Vec::new();
        let mut failed = false;
        for (task, bytes, merged, memory) in finished {
            self.under_way -= 1;
            self.old_under_way -= usize::from(task.old);
            self.folds_under_way -= usize::from(task.fold);
            self.rows_under_way = self.rows_under_way.saturating_sub(rows_of(&task));
            if task.old {
                self.old_rows_under_way = self.old_rows_under_way.saturating_sub(rows_of(&task));
            }
            self.old_need = self.old_need.saturating_sub(memory.as_ref().map_or(0, |memory| memory.bytes));
            drop(memory);
            self.held -= bytes;
            for (manifest, _) in &task.manifests {
                self.busy.remove(&manifest.path);
                self.old_busy.remove(&manifest.path);
            }
            match merged {
                Ok(files) => {
                    for file in &files {
                        if task.fold {
                            // Counted as a fold, once it is in the table.
                        } else if task.old {
                            metrics.old_source_files.fetch_add(file.sources as u64, Relaxed);
                        } else {
                            metrics.merged_files.fetch_add(1, Relaxed);
                            metrics.merge_source_files.fetch_add(file.sources as u64, Relaxed);
                            metrics.merge_from_memory.fetch_add(file.from_memory as u64, Relaxed);
                        }
                        metrics.merge_bytes.fetch_add(file.file.size + file.index_bytes, Relaxed);
                        metrics.merge_fetch_ns.fetch_add(file.fetch_ns, Relaxed);
                        metrics.merge_splice_ns.fetch_add(file.splice_ns, Relaxed);
                        metrics.merge_again_rows.fetch_add(file.again_rows, Relaxed);
                        metrics.merge_index_ns.fetch_add(file.index_ns, Relaxed);
                        metrics.merge_index_wait_ns.fetch_add(file.index_wait_ns, Relaxed);
                        metrics.merge_index_pour_ns.fetch_add(file.index_pour_ns, Relaxed);
                        metrics.merge_store_ns.fetch_add(file.store_ns, Relaxed);
                    }
                    made.push(Made::of(task, files.into_iter().map(|merged| merged.file).collect()));
                }
                // Given up for the table being closed: nothing failed.
                Err(err) if err.is::<Left>() || err.is::<Stopped>() => {}
                // Nor for what another writer has made of its commits.
                Err(err) if err.is::<Overtaken>() => {
                    metrics.merges_overtaken.fetch_add(1, Relaxed);
                    let Tried { what, manifests, files, rows, first, .. } = Tried::of(&task);
                    self.say(format!(
                        "{what} is ended where it was: another writer has taken a commit of it out of the table, which would have refused what it was making. Its other commits are free to be planned again with what is beside them now ({files} files of {} commits, {rows} rows, the first {first})",
                        manifests.len()
                    ));
                }
                // Refused for what one word's positions would come to:
                // the table's merges are held to fewer bytes, and the plan
                // that follows takes these commits within them.
                Err(err) if self.hold(&Tried::of(&task), &err) => {}
                Err(err) if self.leave_long(&task, &err) => {}
                Err(err) => {
                    // Its commits are free again, and a plan takes them
                    // once its wait is over.
                    self.fail(&Tried::of(&task), "failed", &err);
                    metrics.merge_failures.fetch_add(1, Relaxed);
                    failed = true;
                }
            }
        }
        self.said[0].set(&metrics.merge_held_bytes, self.held);
        if failed && !self.stops && !*self.leaving.borrow() {
            #[cfg(test)]
            (self.read_anew += 1);
            if let Err(err) = table.refresh().await {
                eprintln!("the table was not read anew after a merge of it failed, and is after the next that does: {err:#}");
            }
        }
        if !made.is_empty() {
            self.put_in(table, made).await;
        }
        self.said[6].set(&metrics.merges_waiting_after_failure, self.waiting_after());
        self.look_at_those_under_way(table);
    }

    /// Put what these merges made in the table ([`put_in`]), and count what
    /// became of each.
    async fn put_in(&mut self, table: &mut Table, made: Vec<Made>) {
        let (started, metrics) = (Instant::now(), self.metrics.clone());
        // The merged files of one that is not put in are in the store and
        // the table does not name them: its rows stay where they were, and
        // it is one that failed. One a commit of which another writer took
        // is told so, and not that it is tried again.
        let put = put_in(table, made, |lost, err| {
            for made in &lost {
                self.fail(&made.tried, "could not put what it made in its sources' place", &err);
            }
            metrics.merge_failures.fetch_add(lost.len() as u64, Relaxed);
        });
        if let Some((outcome, made)) = put.await {
            self.changed = true;
            for made in &made {
                let rows = made.added.iter().map(|file| file.rows).sum::<u64>();
                if made.fold {
                    metrics.folds.fetch_add(1, Relaxed);
                    metrics.fold_rows.fetch_add(rows, Relaxed);
                    metrics.fold_files.fetch_add(made.added.len() as u64, Relaxed);
                } else if made.old {
                    metrics.old_merges.fetch_add(1, Relaxed);
                    metrics.old_rows_merged.fetch_add(rows, Relaxed);
                } else {
                    metrics.merges.fetch_add(1, Relaxed);
                    metrics.rows_merged.fetch_add(rows, Relaxed);
                }
                metrics.merges_bound_by_bytes.fetch_add(u64::from(made.bound), Relaxed);
                for path in &made.tried.manifests {
                    self.after.remove(path);
                }
            }
            metrics.merge_commits.fetch_add(1, Relaxed);
            metrics.commit_conflicts.fetch_add(u64::from(outcome.conflicts), Relaxed);
            metrics.file_list_ns.fetch_add(outcome.file_list_ns, Relaxed);
            metrics.file_list_bytes.fetch_add(outcome.file_list_bytes, Relaxed);
        }
        metrics.merge_commit_ns.fetch_add(started.elapsed().as_nanos() as u64, Relaxed);
    }

    /// The table is being closed: a merge still waiting for its place
    /// gives up ([`Left`]), now and from here on. [`Merger::drain`] then
    /// waits only for those that had begun.
    pub(crate) fn leave(&mut self) {
        self.leaving.send_replace(true);
    }

    /// A compactor is stopping, told to or with nothing left to do, and
    /// begins nothing more. Its merges of fresh commits under way are
    /// finished ([`Merger::drain`]), and one of old files is ended where
    /// it is ([`Merger::end`]). A merge that fails from here on, or whose
    /// files the table does not take, is not tried again here, and the
    /// log says so and not that it is tried again ([`Merger::fail`]). It
    /// is remembered as any other is: what the compactor says of its
    /// table as it goes names it as owed.
    pub(crate) async fn stop(&mut self, table: &mut Table) {
        self.stops = true;
        self.drain(table).await;
        self.end(table).await;
    }

    /// Wait for the merges under way and put their files in the table. No
    /// new merge begins. A merge of old files is not waited for: a server
    /// that is stopping ends it where it is ([`Merger::end`]). A wait that
    /// lasts ([`SAYS_AFTER`]) is said as it begins, with what it is for, and
    /// again when it is over: a merge of many rows takes seconds and one of
    /// rows whose words are mostly their own minutes, and a server that is
    /// told to stop and does not is otherwise taken for one that hangs.
    pub(crate) async fn drain(&mut self, table: &mut Table) {
        let (began, mut said) = (tokio::time::Instant::now(), false);
        while self.under_way > self.old_under_way {
            let ended = match said {
                true => self.done_rx.recv_async().await,
                false => match tokio::time::timeout_at(began + SAYS_AFTER, self.done_rx.recv_async()).await {
                    Ok(ended) => ended,
                    Err(_) => {
                        let (merges, rows) = (self.under_way - self.old_under_way, self.rows_under_way.saturating_sub(self.old_rows_under_way));
                        self.say(format!(
                            "the table at {} waits for {merges} {} of {rows} rows to end before it is let go: what a merge under way makes is put in the table, and no other is begun. Its commits are made",
                            self.store.url,
                            if merges == 1 { "merge" } else { "merges" }
                        ));
                        said = true;
                        continue;
                    }
                },
            };
            let Ok(first) = ended else { break };
            self.settle(table, Some(first)).await;
            self.gauges();
        }
        if said {
            self.say(format!("the table at {}: the merges it waited for have ended, after {:.1} s", self.store.url, began.elapsed().as_secs_f64()));
        }
    }

    /// Said in the log, and kept where a test asks what was said.
    fn say(&mut self, said: String) {
        eprintln!("{said}");
        #[cfg(test)]
        self.told.push(said);
    }

    /// The table is being closed, after [`Merger::drain`]: the work on old
    /// files still under way is ended where it is ([`Stopped`]). Left to
    /// itself it went on with nobody to take what it made, or was cut off
    /// with its process; either way the parts it had sent of a file stayed
    /// in the store, which keeps the parts of an upload that is neither
    /// ended nor given up, and no look over the store finds them. So each
    /// is let go of, and what it was sending is given up by tasks of its
    /// own. The work is waited for, a moment as a rule and [`END_WITHIN`]
    /// at the most, one that had just ended being put in the table, which
    /// takes what a commit takes. What was being sent is not waited for
    /// here: a server waits for it table by table ([`Merger::close`]), and
    /// a compactor once, as its program ends ([`crate::sink::settling`]).
    pub(crate) async fn end(&mut self, table: &mut Table) {
        if self.under_way > 0 {
            self.stopping.send_replace(true);
            let by = tokio::time::Instant::now() + END_WITHIN;
            while self.under_way > 0 {
                let Ok(Ok(first)) = tokio::time::timeout_at(by, self.done_rx.recv_async()).await else { break };
                self.settle(table, Some(first)).await;
                self.gauges();
            }
            self.stopping.send_replace(false);
        }
    }

    /// [`Merger::end`], and then a wait for what was being sent to be
    /// given up, as long again at the most: for a table of a server,
    /// which closes one table while it goes on and each of them as it
    /// stops. The table's own uploads that nothing waits for any more are
    /// waited for ([`Store::uploads_settled`]), and where some have not
    /// ended by then the log says how many. Not those of the server's
    /// other tables, whether their senders wait for them or nobody does:
    /// a store that answers no giving up for a while would else hold the
    /// close of every table that long, one after another, and have each
    /// speak of uploads that are not its own. A table with no such upload
    /// waits for nothing and says nothing.
    pub(crate) async fn close(&mut self, table: &mut Table) {
        self.end(table).await;
        if let Some(said) = self.store.uploads_settled().await {
            self.say(said);
        }
    }

    /// [`Merger::drain`], waiting for a merge of old files as well.
    #[cfg(test)]
    pub(crate) async fn drain_all(&mut self, table: &mut Table) {
        while self.under_way > 0 {
            let Ok(first) = self.done_rx.recv_async().await else { break };
            self.settle(table, Some(first)).await;
            self.gauges();
        }
    }
}

impl Drop for Merger {
    /// A merger that is gone is in none of the figures it shared with the
    /// others of its process: a merge of old files it left under way is
    /// no longer counted, as nothing is left to say when it ends. It is let
    /// go of, for nobody can tell it to stop any more, and gives back itself
    /// the memory it was let have ([`Memory`]).
    fn drop(&mut self) {
        let metrics = self.metrics.clone();
        let gauges = [
            &metrics.merge_held_bytes,
            &metrics.left_writers,
            &metrics.old_rows_waiting,
            &metrics.merges_in_flight,
            &metrics.old_merges_in_flight,
            &metrics.merge_rows_under_way,
            &metrics.merges_waiting_after_failure,
            &metrics.merge_tables_bound_for_positions,
            &metrics.merge_bound_for_positions_bytes,
            &metrics.old_rows_failed,
        ];
        for (said, gauge) in self.said.iter().zip(gauges) {
            said.set(gauge, 0);
        }
        self.waiting_said.set(&self.catch_up.waiting, 0);
        self.catch_up.look(&self.metrics);
        if let Some(behind) = &self.behind {
            behind.gone();
        }
    }
}

/// What the mergers of one process share: the places for merged files
/// being built, the places for merges of old files, and what the merges of
/// old files under way need together.
#[derive(Debug, Clone)]
pub struct Places {
    jobs: Arc<Semaphore>,
    old_jobs: Arc<Semaphore>,
    /// How many of those may be had at once, for the processors there are;
    /// nothing where there is one place for all ([`Places::one`]).
    at_work: Option<Arc<AtWork>>,
    old_need: Arc<AtomicU64>,
    /// What those at work need, of old files and of fresh ones, those that
    /// wait for room among them; and what says whether there is.
    need: Arc<AtomicU64>,
    room: Room,
    catch_up: Arc<CatchUp>,
}

/// Whether the merges of old files and the folds of a server catch up.
///
/// What such work has of the machine follows the processors the server
/// leaves idle ([`old_room`]), and beside an ingest that leaves none it has
/// one place. Of ten thousand million rows of ninety days, sent as fast as
/// the server took them, one place merged a fifth less than what came due,
/// and no fold began before the last row was in: 0.6 million rows a second
/// were put off for as long as the load lasted, and would have been for as
/// long as any.
///
/// So once as many rows wait in all the server's tables together as
/// `--merge-old-behind-rows`, the places no longer wait for processors to
/// be idle: each table may have as many of them as the server was told
/// (`--merge-old-jobs`), all together no more than half of its processors
/// ([`at_work_most`]), and the ingest has less of the machine meanwhile,
/// which slows its senders down. On fewer than four processors that is one
/// place as before, and the merges and the folds have it in turns
/// ([`Merger::next_of`]). That ends when a
/// tenth as many wait. A half would end it with every fold still waiting:
/// the merges come first in a plan and are soon done, and it is the folds
/// that take long.
#[derive(Debug, Default)]
pub(crate) struct CatchUp {
    /// From how many rows on; never where it is zero.
    from: u64,
    /// The places there are, of the server's.
    places: usize,
    /// The rows that wait in all its tables, as their mergers last said.
    waiting: AtomicU64,
    now: std::sync::atomic::AtomicBool,
}

impl CatchUp {
    /// Whether they do now, as last looked at.
    fn now(&self) -> bool {
        self.now.load(Relaxed)
    }

    /// Look again, at what a plan has just said.
    fn look(&self, metrics: &Metrics) {
        let to = if self.now() { self.from.div_ceil(10) } else { self.from };
        let now = self.from > 0 && self.waiting.load(Relaxed) >= to;
        if self.now.swap(now, Relaxed) != now {
            metrics.old_merges_catching_up.store(u64::from(now), Relaxed);
        }
    }
}

/// The merges of old files and folds at work in all the tables of a server
/// together: no more of them at once than it was last told, which follows
/// its processors ([`at_work_most`]). Each table's merger begins as many as
/// it finds room for, and knows nothing of the others' that began before
/// or will after it.
#[derive(Debug)]
struct AtWork {
    turns: Arc<Semaphore>,
    /// How many there may be, and how many of those at work are to give
    /// their turn to nobody when they end: there are more than there may be.
    most: std::sync::Mutex<(usize, usize)>,
}

/// The turn of one that is at work.
struct Turn {
    of: Arc<AtWork>,
    turn: Option<tokio::sync::OwnedSemaphorePermit>,
}

impl AtWork {
    fn of(most: usize) -> AtWork {
        AtWork { turns: Arc::new(Semaphore::new(most)), most: std::sync::Mutex::new((most, 0)) }
    }

    fn most(&self) -> std::sync::MutexGuard<'_, (usize, usize)> {
        self.most.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// No more than `most` from now on. Those at work go on.
    fn hold_to(&self, most: usize) {
        let mut now = self.most();
        if most > now.0 {
            let kept = now.1.min(most - now.0);
            now.1 -= kept;
            self.turns.add_permits(most - now.0 - kept);
        } else {
            let fewer = now.0 - most;
            now.1 += fewer - self.turns.forget_permits(fewer);
        }
        now.0 = most;
    }

    /// Wait to be one of them, in the order they came.
    async fn one(self: Arc<Self>) -> Result<Turn> {
        let turn = self.turns.clone().acquire_owned().await?;
        Ok(Turn { of: self, turn: Some(turn) })
    }
}

impl Drop for Turn {
    fn drop(&mut self) {
        let mut most = self.of.most();
        if let Some(turn) = self.turn.take().filter(|_| most.1 > 0) {
            most.1 -= 1;
            turn.forget();
        }
    }
}

/// The count of what the server holds, once it is made: it asks the places
/// what the merges need, so they do not keep it.
pub(crate) type Room = Arc<std::sync::OnceLock<std::sync::Weak<crate::held::Held>>>;

/// Whether there is room for what is held and is to be. Where nothing is
/// counted there is.
pub(crate) fn is_room(room: &Room) -> bool {
    room.get().and_then(std::sync::Weak::upgrade).is_none_or(|held| held.is_room())
}

/// How long a merge that has its place waits for the batches to leave it
/// what it needs, and how often it looks whether they have.
const ROOM_WAIT: Duration = Duration::from_secs(10);
const ROOM_LOOK: Duration = Duration::from_millis(20);

/// Until there is room for what is held and is to be, or [`ROOM_WAIT`] is
/// over: a server with too little for its load goes on merging.
async fn room_in(room: &Room) {
    let since = Instant::now();
    while !is_room(room) && since.elapsed() < ROOM_WAIT {
        tokio::time::sleep(ROOM_LOOK).await;
    }
}

/// Whether a merge of old files or a fold that needs `need` has memory beside
/// those that need `all` together: the first whatever it needs, and another
/// while they need together no more than `most`.
fn fits(all: u64, need: u64, most: u64) -> bool {
    all == 0 || all + need <= most
}

/// The memory a merge of old files or a fold was let have, counted with what
/// those of the process's other tables were for as long as this is there:
/// however the merge ends, and where it does not begin; and of one that is
/// let go of for as long as a thread of it is there ([`Work`]).
pub(crate) struct Memory {
    all: Arc<AtomicU64>,
    bytes: u64,
}

impl Memory {
    /// `bytes` of it, where they have room beside `all` ([`fits`]). The look
    /// and the taking are one step: the tables of a process plan each on a
    /// task of its own, and of two that looked before either took, both
    /// had the room of one.
    fn taken(all: &Arc<AtomicU64>, bytes: u64, most: u64) -> Option<Memory> {
        all.try_update(Relaxed, Relaxed, |all| fits(all, bytes, most).then_some(all + bytes)).ok()?;
        Some(Memory { all: all.clone(), bytes })
    }
}

impl Drop for Memory {
    fn drop(&mut self) {
        self.all.fetch_sub(self.bytes, Relaxed);
    }
}

/// What a merge at work needs, counted for as long as this is there: until
/// it has ended, and its threads have ([`Work`]).
struct Need {
    of: Arc<AtomicU64>,
    metrics: Arc<Metrics>,
    bytes: u64,
}

impl Need {
    /// One more is at work, that needs `bytes`.
    fn of(of: &Arc<AtomicU64>, metrics: &Arc<Metrics>, bytes: u64) -> Need {
        of.fetch_add(bytes, Relaxed);
        metrics.merge_need_bytes.fetch_add(bytes, Relaxed);
        Need { of: of.clone(), metrics: metrics.clone(), bytes }
    }
}

impl Drop for Need {
    fn drop(&mut self) {
        self.of.fetch_sub(self.bytes, Relaxed);
        self.metrics.merge_need_bytes.fetch_sub(self.bytes, Relaxed);
    }
}

impl Places {
    /// Merges begin where `held` has room for them, from now on.
    pub(crate) fn held_to(&self, held: &Arc<crate::held::Held>) {
        let _ = self.room.set(Arc::downgrade(held));
    }

    /// What the merges at work need together.
    pub(crate) fn need(&self) -> u64 {
        self.need.load(Relaxed)
    }

    /// A merge at work that needs `bytes`, for as long as what this gives is
    /// kept: for a test.
    #[cfg(test)]
    pub(crate) fn needs_for_tests(&self, metrics: &Arc<Metrics>, bytes: u64) -> impl Sized {
        Need::of(&self.need, metrics, bytes)
    }

    /// What the merges of old files and the folds under way are counted to
    /// need together, for a test.
    #[cfg(test)]
    pub(crate) fn old_need(&self) -> u64 {
        self.old_need.load(Relaxed)
    }

    /// `jobs` merged files of fresh commits built at once, and `old_jobs`
    /// merges of old files under way.
    pub fn new(jobs: usize, old_jobs: usize) -> Places {
        Places { jobs: Arc::new(Semaphore::new(jobs.max(1))), old_jobs: Arc::new(Semaphore::new(old_jobs.max(1))), at_work: Some(Arc::new(AtWork::of(old_jobs.max(1)))), old_need: Arc::new(AtomicU64::new(0)), need: Default::default(), room: Default::default(), catch_up: Arc::new(CatchUp { places: old_jobs, ..Default::default() }) }
    }

    /// One place for all of it, where there is no memory for a merge of fresh
    /// commits beside a merge of old files or a fold: they take turns, in the
    /// order they came. A merge has one place and waits for no other while it
    /// has it.
    pub fn one() -> Places {
        let place = Arc::new(Semaphore::new(1));
        Places { jobs: place.clone(), old_jobs: place, at_work: None, old_need: Arc::new(AtomicU64::new(0)), need: Default::default(), room: Default::default(), catch_up: Arc::new(CatchUp { places: 1, ..Default::default() }) }
    }

    /// Merges of old files and folds catch up from now on once `rows` rows
    /// wait for them ([`CatchUp`]); never for zero.
    pub fn catching_up_from(self, rows: u64) -> Places {
        let places = self.catch_up.places;
        Places { catch_up: Arc::new(CatchUp { from: rows, places, ..Default::default() }), ..self }
    }

    /// A place for a merged file being built, taken by a test.
    #[cfg(test)]
    pub(crate) async fn taken(&self) -> tokio::sync::OwnedSemaphorePermit {
        self.jobs.clone().acquire_owned().await.expect("the places")
    }

    /// One place of the fresh files' merges, had by a test until it is given
    /// back, whoever comes before.
    #[cfg(test)]
    pub(crate) fn hold(&self) {
        self.jobs.try_acquire().expect("a place").forget();
    }

    #[cfg(test)]
    pub(crate) fn give_back(&self) {
        self.jobs.add_permits(1);
    }

    /// A place for a merge of old files, taken by a test.
    #[cfg(test)]
    pub(crate) async fn old_taken(&self) -> tokio::sync::OwnedSemaphorePermit {
        self.old_jobs.clone().acquire_owned().await.expect("the places")
    }
}

/// The rows of a file that a merge of old files is to make, from the
/// merge's beginning until the file has its place among those the tables
/// of a process share, or the merge is given up. Until then they wait as
/// the rows of a merge that has not begun do, and are counted with them
/// (`old_rows_waiting`), and among its table's: a compactor of many tables
/// begins a merge in each, and is behind by those that have no place as by
/// those not begun.
struct NoPlace(Arc<Metrics>, Arc<AtomicU64>, u64);

impl NoPlace {
    fn new(metrics: &Arc<Metrics>, table: &Arc<AtomicU64>, rows: u64) -> NoPlace {
        metrics.old_rows_waiting.fetch_add(rows, Relaxed);
        table.fetch_add(rows, Relaxed);
        NoPlace(metrics.clone(), table.clone(), rows)
    }
}

impl Drop for NoPlace {
    fn drop(&mut self) {
        self.0.old_rows_waiting.fetch_sub(self.2, Relaxed);
        self.1.fetch_sub(self.2, Relaxed);
    }
}

/// The memory a merge needs while it runs, as near as its plan can say,
/// for each file it makes: of the rows and of the indexes what a merge that
/// reads them a part at a time holds ([`crate::merge::Streaming`]): the
/// same whatever the size of the file, until the file is so large that it
/// is sent in larger parts ([`crate::merge::Streaming::sized`]). A merge
/// whose file outgrows its parts and is made again in the largest holds
/// more than this, which no plan can say of it beforehand: it counts
/// that itself, when it happens ([`crate::merge::NEEDED`]).
pub(crate) fn need_of(task: &Task) -> u64 {
    // A fold holds the file it is building and the row group it reads,
    // whatever its sources hold: see [`crate::fold`].
    if task.fold {
        return 2 << 30;
    }
    task.outputs
        .iter()
        .map(|files| need_of_file(files))
        .sum()
}

/// The same for one of its files.
fn need_of_file(files: &[LiveFile]) -> u64 {
    let how = crate::merge::Streaming::default().sized_for(files.iter());
    how.held_bytes() + how.index_held_bytes(files.iter().filter_map(|file| file.index.as_ref().map(|index| index.size)))
}

/// The rows a merge puts together.
fn rows_of(task: &Task) -> u64 {
    task.outputs.iter().flatten().map(|file| file.rows).sum()
}

/// The processor seconds this server has used.
fn cpu_used() -> f64 {
    let (user, system) = crate::metrics::cpu_seconds();
    user + system
}

/// How many merges of files of days long past may be under way at once on
/// a machine of `cores` processors of which the server keeps `busy_cores`
/// busy, its merges of old files among them: one, and one more for every
/// two processors left idle, up to `jobs`. Such a merge takes a processor
/// while it builds its file. (Memory bounds them as well: [`need_of`].) Beside an ingest that fills the machine there
/// is one, which is what the ingest rate was measured to bear; a server at
/// rest, or one that takes rows at half of what it could, catches up with
/// what waits on the processors it is not using.
pub(crate) fn old_room(jobs: usize, cores: f64, busy_cores: f64) -> usize {
    let idle = (cores - busy_cores).max(0.0);
    (1 + (idle / 2.0) as usize).min(jobs.max(1))
}

/// How many of them a server may have at work at once in all its tables
/// together: as many as half of its processors, or as [`old_room`] gives one
/// table where it leaves more idle than that, up to `jobs`; and one on fewer
/// than four processors, where two would take what the ingest has, whichever
/// tables they are of. Such a merge takes a processor while it is at work.
pub(crate) fn at_work_most(jobs: usize, cores: f64, busy_cores: f64) -> usize {
    if cores < 4.0 {
        return 1;
    }
    ((cores / 2.0) as usize).min(jobs.max(1)).max(old_room(jobs, cores, busy_cores))
}

fn size_of(data: &Bytes, index: &Option<Bytes>) -> u64 {
    data.len() as u64 + index.as_ref().map_or(0, |index| index.len() as u64)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::behind::Refusal;

    /// A table that is closed waits for the work on old files it has ended
    /// to say that it is done, [`END_WITHIN`] and no longer; and then for
    /// those of its own uploads that nothing waits for, as long again at
    /// the most, and says how many it leaves. What another table of its
    /// process is giving up, into a store that does not answer, it
    /// neither waits for nor speaks of.
    #[tokio::test(start_paused = true)]
    async fn a_table_that_is_closed_waits_a_bounded_time_for_the_work_it_ends() {
        use crate::sink::tests::Sent;
        let near = |waited: Duration, bound: Duration| waited >= bound && waited < bound + Duration::from_secs(1);
        let cfg = || MergeConfig { policy: Policy::default(), jobs: 1, old_jobs: 1, fetches: 1, keep_bytes: 0, left_after: None, quiet: None, runtime: tokio::runtime::Handle::current(), fold: None };
        // One table lets go of an upload, and its store answers nothing
        // to the giving up: that upload is nobody's to wait for but the
        // table's own, when it is closed.
        let (silent, sent) = Sent::over(u64::MAX);
        sent.silent.store(true, Relaxed);
        let mut theirs = Table::open_or_create(silent.clone(), crate::iceberg::TableOptions::default()).await.unwrap();
        let mut their_merger = Merger::new(cfg(), silent.clone(), Shape::Otel, false, Arc::new(Metrics::default()), None);
        let mut upload = crate::sink::Upload::begin(&silent, &silent.key("data/let-go.parquet"), 1024).await.unwrap();
        upload.put(Bytes::from(vec![7u8; 1024]));
        drop(upload);
        // Another table of the process, with nothing under way and no
        // upload of its own: its close takes no time and says nothing.
        let store = Store { store: Arc::new(object_store::memory::InMemory::new()), prefix: String::new(), url: "memory:///closed".to_string(), pointer: None, again: None };
        let mut table = Table::open_or_create(store.clone(), crate::iceberg::TableOptions::default()).await.unwrap();
        let mut merger = Merger::new(cfg(), store, Shape::Otel, false, Arc::new(Metrics::default()), None);
        let began = tokio::time::Instant::now();
        merger.close(&mut table).await;
        assert_eq!((began.elapsed(), merger.told.len()), (Duration::ZERO, 0), "{:?}", merger.told);
        // The table whose upload it is waits for it as long as a table
        // may, and says that it leaves one.
        let began = tokio::time::Instant::now();
        their_merger.close(&mut theirs).await;
        assert!(near(began.elapsed(), Duration::from_secs(20)), "{:?}", began.elapsed());
        assert!(matches!(their_merger.told.as_slice(), [said] if said.starts_with("1 uploads of the table at memory:///sent/") && said.contains("still being ended or given up 20 s after it was closed") && !said.contains("left to the store")), "{:?}", their_merger.told);
        // With work that never says it is done, the other table waits
        // that work's bound, and no longer for an upload that is not its
        // own.
        merger.under_way = 1;
        let began = tokio::time::Instant::now();
        tokio::time::timeout(Duration::from_secs(3600), merger.close(&mut table)).await.expect("a table was not closed, for work that did not say it was done");
        assert!(near(began.elapsed(), END_WITHIN) && merger.told.is_empty(), "{:?} {:?}", began.elapsed(), merger.told);
        merger.under_way = 0;
    }

    /// Beside an ingest that leaves no processor idle a server makes one
    /// merge of old files at a time and no fold, however many rows wait. Told
    /// from how many rows on it is to catch up, it then begins as many as it
    /// has places, a fold among them, and goes on so until a tenth as many
    /// wait; told zero it never does.
    #[tokio::test]
    async fn a_server_that_is_behind_has_more_merges_of_old_files_at_once_and_a_fold_among_them() {
        const DAY: i64 = 86_400_000_000_000;
        let store = Store { store: Arc::new(object_store::memory::InMemory::new()), prefix: String::new(), url: "memory:///behind".to_string(), pointer: None, again: None };
        let mut table = Table::open_or_create(store.clone(), crate::iceberg::TableOptions::default()).await.unwrap();
        // Four merges of three files of the first day each, three folds of
        // late rows of two days each, and a fresh file. No file is there:
        // no merge is to have its place here.
        let old = (0..12i64).map(|n| (format!("ab-{n:02}"), 450, n * 1_000_000_000, n * 1_000_000_000 + 999));
        let late = (0..3i64).map(|n| (format!("late-ab-{n:02}"), 120, 2 * DAY + n, 4 * DAY + n));
        for (name, rows, min_ts_ns, max_ts_ns) in old.chain(late).chain([("ab-99".to_string(), 60, 100 * DAY, 100 * DAY + 999)]) {
            let file = DataFile { path: store.url_for(&format!("data/{name}.parquet")), size: 4096, rows, min_ts_ns, max_ts_ns, sorted: true, day: None, stats: None, index: None, index_blob: None };
            table.append(&[file], None).await.unwrap();
        }
        let policy = Policy { target_rows: 100, old_target_rows: 1000, old_after_ns: DAY, fold_late: true, ..Policy::default() };
        let fold = crate::fold::Fold { index: crate::engine::DEFAULT_INDEX.parse().unwrap(), parquet: Default::default(), day_rows: 0, room: crate::fold::room() };
        for (from, places, planned, then) in [(1000, Places::new(1, 4), (1, 0), (3, 1)), (0, Places::new(1, 4), (1, 0), (1, 0)), (1000, Places::one(), (1, 0), (1, 0))] {
            let places = places.catching_up_from(from);
            let _held = places.old_jobs.clone().acquire_many_owned(places.old_jobs.available_permits() as u32).await.unwrap();
            let cfg = MergeConfig { policy, jobs: 1, old_jobs: 4, fetches: 1, keep_bytes: 0, left_after: None, quiet: None, runtime: tokio::runtime::Handle::current(), fold: Some(fold.clone()) };
            let metrics = Arc::new(Metrics::default());
            let mut merger = Merger::new(cfg, store.clone(), Shape::Otel, false, metrics.clone(), None);
            merger.share(&places);
            // Sixteen processors, all of them busy whenever it looks.
            (merger.cores, merger.busy_cores, merger.looked.0) = (16.0, 16.0, Instant::now() + Duration::from_secs(3600));
            let catches_up = || metrics.old_merges_catching_up.load(Relaxed) == 1;
            merger.plan(&mut table).await;
            assert_eq!((merger.old_under_way - merger.folds_under_way, merger.folds_under_way), planned, "from {from}");
            assert_eq!((metrics.old_rows_waiting.load(Relaxed), places.catch_up.waiting.load(Relaxed)), (4 * 1350 + 3 * 120, 3 * 1350 + 3 * 120), "from {from}");
            assert_eq!(catches_up(), from > 0);
            merger.plan(&mut table).await;
            assert_eq!((merger.old_under_way - merger.folds_under_way, merger.folds_under_way), then, "from {from}");
            assert_eq!(catches_up(), from > 0);
            // Until a tenth as many wait, in all the tables together.
            let other = crate::metrics::Part::default();
            merger.waiting_said.set(&places.catch_up.waiting, 40);
            for (theirs, on) in [(60, from > 0), (59, false), (900, false), (960, from > 0)] {
                other.set(&places.catch_up.waiting, theirs);
                places.catch_up.look(&metrics);
                assert_eq!(catches_up(), on, "from {from}, {theirs}");
            }
            // A table that is closed has none that wait.
            other.set(&places.catch_up.waiting, 99);
            drop(merger);
            assert!(!catches_up() && places.catch_up.waiting.load(Relaxed) == 99);
        }
        // No more than half of the processors, and one where that is none,
        // but where they are idle.
        assert_eq!([64.0, 16.0, 6.0, 4.0, 3.0, 2.0, 1.0].map(|cores| at_work_most(4, cores, cores)), [4, 4, 3, 2, 1, 1, 1]);
        assert_eq!([at_work_most(12, 16.0, 16.0), at_work_most(1, 16.0, 16.0), at_work_most(4, 4.0, 0.0), at_work_most(4, 2.0, 0.0)], [8, 1, 3, 1]);
    }

    /// A server that keeps its table merges what a writer left behind that is
    /// gone. That may be more than the server lets its own senders make wait,
    /// and is not held against them; the table is behind with it all the same.
    #[tokio::test]
    async fn what_a_writer_that_is_gone_left_waiting_is_not_held_against_a_servers_own_senders() {
        const DAY: i64 = 86_400_000_000_000;
        let store = Store { store: Arc::new(object_store::memory::InMemory::new()), prefix: String::new(), url: "memory:///left-behind".to_string(), pointer: None, again: None };
        let mut table = Table::open_or_create(store.clone(), crate::iceberg::TableOptions::default()).await.unwrap();
        // Four merges of three files each, whoever made them, and a newer file.
        for writer in ["gone", "here"] {
            table.write_as(Some(writer));
            for (n, min_ts_ns) in (0..12i64).map(|n| (n, n * 1_000_000_000)).chain([(99, 100 * DAY)]) {
                let file = DataFile { path: store.url_for(&format!("data/{writer}-{n:02}.parquet")), size: 4096, rows: 450, min_ts_ns, max_ts_ns: min_ts_ns + 999, sorted: true, day: None, stats: None, index: None, index_blob: None };
                table.append(&[file], None).await.unwrap();
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let policy = Policy { target_rows: 100, old_target_rows: 1000, old_after_ns: DAY, ..Policy::default() };
        for (me, waits, refuses) in [("another", 7, false), ("here", 7, true)] {
            // As many as one merge puts together.
            let refused_from = 1350;
            let cfg = MergeConfig { policy, jobs: 1, old_jobs: 1, fetches: 1, keep_bytes: 0, left_after: Some(Duration::ZERO), quiet: None, runtime: tokio::runtime::Handle::current(), fold: None };
            let metrics = Arc::new(Metrics::default());
            let mut merger = Merger::new(cfg, store.clone(), Shape::Otel, false, metrics.clone(), Some(me.to_string()));
            let places = Places::new(1, 1);
            let _held = places.old_taken().await;
            merger.share(&places);
            merger.keeps(true);
            let behind = Arc::new(Behind::said_after("memory:///left-behind".into(), crate::behind::By::Server(1), 0, Refusal { from: refused_from, after: Duration::ZERO }, Duration::ZERO, metrics.clone()));
            // None of its own had waited when it opened the table.
            behind.look(0, 0, Instant::now());
            merger.watched(behind.clone());
            // At the second plan what the first began has no place yet, and
            // is under way.
            merger.plan(&mut table).await;
            merger.plan(&mut table).await;
            assert_eq!(metrics.left_writers.load(Relaxed), if me == "here" { 1 } else { 2 });
            assert_eq!((metrics.old_rows_waiting.load(Relaxed), merger.old_under_way), ((waits + 1) * 1350, 1), "{me}");
            assert_eq!((behind.refuses(), metrics.tables_behind.load(Relaxed)), (refuses, 1), "{me}: {:?}", merger.told);
        }
    }

    /// Nor is it where those merges fail, whose files are not there, with as
    /// many of the server's own rows at work as may wait and none waiting.
    #[tokio::test]
    async fn failed_merges_of_what_a_writer_left_are_not_held_against_a_servers_own_senders() {
        let (store, mut table) = due("left-failing", 0).await;
        let of = async |table: &mut Table, writer: &str, merges: i64| {
            table.write_as(Some(writer));
            for n in 0..3 * merges {
                let file = DataFile { path: store.url_for(&format!("data/{writer}-{n:02}.parquet")), size: 4096, rows: 450, min_ts_ns: n * 1_000_000_000, max_ts_ns: n * 1_000_000_000 + 999, sorted: true, day: None, stats: None, index: None, index_blob: None };
                table.append(&[file], None).await.unwrap();
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        };
        of(&mut table, "gone", 4).await;
        let metrics = Arc::new(Metrics::default());
        let cfg = MergeConfig { left_after: Some(Duration::ZERO), ..for_due(2) };
        let mut merger = Merger::new(cfg, store.clone(), Shape::Otel, false, metrics.clone(), Some("here".to_string()));
        let places = Places::new(1, 2);
        merger.share(&places);
        merger.keeps(true);
        (merger.cores, merger.busy_cores, merger.looked.0) = (16.0, 0.0, Instant::now() + Duration::from_secs(3600));
        let behind = Arc::new(Behind::said_after("the table".into(), crate::behind::By::Server(2), 0, Refusal { from: 2000, after: Duration::ZERO }, Duration::ZERO, metrics.clone()));
        behind.look(0, 0, Instant::now());
        merger.watched(behind.clone());
        let began = Instant::now();
        while merger.after.len() < 12 || !merger.idle() {
            assert!(began.elapsed() < Duration::from_secs(60), "the merges do not fail");
            merger.plan(&mut table).await;
            assert!(!behind.refuses());
            while !merger.idle() {
                let first = merger.done_rx.recv_async().await.unwrap();
                merger.settle(&mut table, Some(first)).await;
            }
        }
        // They wait for their next tries, and two merges of the server's own
        // have both places.
        merger.after.values_mut().for_each(|failed| failed.not_before = Instant::now() + Duration::from_secs(3600));
        let short = crate::held::Held::new(1, metrics.clone(), || 1 << 30);
        places.held_to(&short);
        merger.share(&places);
        of(&mut table, "here", 2).await;
        merger.plan(&mut table).await;
        while places.old_jobs.available_permits() > 0 {
            assert!(began.elapsed() < Duration::from_secs(60), "the server's own merges have no place");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        merger.plan(&mut table).await;
        assert_eq!((merger.old_under_way, metrics.old_rows_waiting.load(Relaxed), metrics.old_rows_failed.load(Relaxed)), (2, 0, 4 * 1350));
        assert_eq!((behind.refuses(), metrics.tables_behind.load(Relaxed)), (false, 1), "{:?}", merger.told);
        // Whoever says how far the table is behind is told which of them are
        // of merges that failed.
        merger.watched(Arc::new(Behind::said_after("the table".into(), crate::behind::By::Server(2), 1000, Refusal::NEVER, Duration::ZERO, metrics.clone())));
        merger.plan(&mut table).await;
        assert!(merger.told.last().is_some_and(|said| said.contains("5400 rows wait") && said.contains("5400 of them are of merges that failed")), "{:?}", merger.told.last());
    }

    /// Fresh commits whose merge fails are tried again as old files are, and
    /// are not among the old rows that wait for it.
    #[tokio::test]
    async fn a_merge_of_fresh_commits_that_fails_leaves_no_old_rows_waiting() {
        let (store, mut table) = due("fresh", 0).await;
        for n in 0..10i64 {
            let file = DataFile { path: store.url_for(&format!("data/cd-{n:03}.parquet")), size: 4096, rows: 5, min_ts_ns: 100 * DAY + n * 1_000, max_ts_ns: 100 * DAY + n * 1_000 + 999, sorted: true, day: None, stats: None, index: None, index_blob: None };
            table.append(&[file], None).await.unwrap();
        }
        let metrics = Arc::new(Metrics::default());
        let mut merger = Merger::new(for_due(1), store, Shape::Otel, false, metrics.clone(), None);
        merger.watched(Arc::new(Behind::said_after("the table".into(), crate::behind::By::Server(1), 1, Refusal { from: 1, after: Duration::ZERO }, Duration::ZERO, metrics.clone())));
        let began = Instant::now();
        while metrics.merge_failures.load(Relaxed) < 3 {
            assert!(began.elapsed() < Duration::from_secs(60), "the merge is not tried again: {:?}", merger.told);
            merger.plan(&mut table).await;
            assert_eq!((merger.old_under_way, metrics.old_rows_failed.load(Relaxed), metrics.old_rows_waiting.load(Relaxed), metrics.tables_behind.load(Relaxed)), (0, 0, 0, 0));
            if let Ok(Ok(first)) = tokio::time::timeout(Duration::from_millis(5), merger.done_rx.recv_async()).await {
                merger.settle(&mut table, Some(first)).await;
            }
        }
        assert!(merger.after.len() >= 10 && merger.read_anew == metrics.merge_failures.load(Relaxed), "{} commits, the table read {} times", merger.after.len(), merger.read_anew);
    }

    /// Of merges of old files and folds, where both have work, the kind that
    /// has nothing under way begins next, and with one place they take turns.
    #[tokio::test]
    async fn merges_of_old_files_and_folds_take_turns_while_a_server_catches_up() {
        let store = Store { store: Arc::new(object_store::memory::InMemory::new()), prefix: String::new(), url: "memory:///turns".to_string(), pointer: None, again: None };
        let cfg = MergeConfig { policy: Policy::default(), jobs: 1, old_jobs: 1, fetches: 1, keep_bytes: 0, left_after: None, quiet: None, runtime: tokio::runtime::Handle::current(), fold: None };
        let mut merger = Merger::new(cfg, store, Shape::Otel, false, Arc::new(Metrics::default()), None);
        let task = |old: bool, fold: bool| Task { manifests: Vec::new(), outputs: Vec::new(), old, fold, bound: false };
        let (fresh, merge, fold) = (|| task(false, false), || task(true, false), || task(true, true));
        let both = VecDeque::from([fresh(), merge(), merge(), fold(), fold()]);
        for (merges, folds, fold_last, next) in [(0, 0, false, Some(3)), (0, 0, true, Some(1)), (2, 0, false, Some(3)), (0, 2, true, Some(1)), (1, 1, false, None)] {
            (merger.old_under_way, merger.folds_under_way, merger.fold_last) = (merges + folds, folds, fold_last);
            assert_eq!(merger.next_of(&both), next, "{merges} merges, {folds} folds, a fold last {fold_last}");
            // One kind alone is taken as it was planned.
            assert_eq!([VecDeque::from([fresh(), merge()]), VecDeque::from([fold(), fold()]), VecDeque::new()].map(|tasks| merger.next_of(&tasks)), [None; 3]);
        }
        (merger.old_under_way, merger.folds_under_way) = (0, 0);
    }

    const DAY: i64 = 86_400_000_000_000;

    /// A table of `merges` merges that are due of three files of its first
    /// day each, 1,350 rows a merge, and a newer file. No file is there.
    async fn due(name: &str, merges: i64) -> (Store, Table) {
        let store = Store { store: Arc::new(object_store::memory::InMemory::new()), prefix: String::new(), url: format!("memory:///{name}"), pointer: None, again: None };
        let mut table = Table::open_or_create(store.clone(), crate::iceberg::TableOptions::default()).await.unwrap();
        for (n, rows, min_ts_ns) in (0..3 * merges).map(|n| (n, 450, n * 1_000_000_000)).chain([(999, 60, 100 * DAY)]) {
            let file = DataFile { path: store.url_for(&format!("data/ab-{n:03}.parquet")), size: 4096, rows, min_ts_ns, max_ts_ns: min_ts_ns + 999, sorted: true, day: None, stats: None, index: None, index_blob: None };
            table.append(&[file], None).await.unwrap();
        }
        (store, table)
    }

    fn for_due(old_jobs: usize) -> MergeConfig {
        let policy = Policy { target_rows: 100, old_target_rows: 1000, old_after_ns: DAY, ..Policy::default() };
        MergeConfig { policy, jobs: 1, old_jobs, fetches: 1, keep_bytes: 0, left_after: None, quiet: None, runtime: tokio::runtime::Handle::current(), fold: None }
    }

    /// A table does not catch up by its merges failing: their rows wait as
    /// they did, while the merges wait to be tried again and while they are.
    /// One whose senders are told to send again for them goes on telling
    /// them so, one that was opened with them does not begin to, and the log
    /// says each of the two once. A merger that goes takes it all with it.
    #[tokio::test]
    async fn a_table_whose_merges_fail_does_not_catch_up_by_that() {
        for (found, refused_from) in [(false, 4000), (true, 2000)] {
            let (store, mut table) = due("failing", 4).await;
            let metrics = Arc::new(Metrics::default());
            let mut merger = Merger::new(for_due(2), store, Shape::Otel, false, metrics.clone(), None);
            merger.share(&Places::new(1, 2));
            // Sixteen processors, and none of them busy.
            (merger.cores, merger.busy_cores, merger.looked.0) = (16.0, 0.0, Instant::now() + Duration::from_secs(3600));
            let behind = Arc::new(Behind::said_after("the table".into(), crate::behind::By::Server(2), 1000, Refusal { from: refused_from, after: Duration::ZERO }, Duration::ZERO, metrics.clone()));
            if !found {
                behind.look(0, 0, Instant::now());
            }
            merger.watched(behind.clone());
            let waiting = || metrics.old_rows_waiting.load(Relaxed) + metrics.old_rows_failed.load(Relaxed);
            let (began, mut tried_again, mut rounds) = (Instant::now(), 0, 0);
            while tried_again < 10 {
                assert!(began.elapsed() < Duration::from_secs(60), "the merges are not tried again");
                merger.plan(&mut table).await;
                // Two of the four begin, and once each has failed they wait
                // again, those that are being tried among them.
                if metrics.merge_failures.load(Relaxed) >= 4 && merger.after.len() == 12 {
                    tried_again += merger.old_under_way;
                    assert_eq!((waiting(), behind.refuses(), metrics.tables_behind.load(Relaxed)), (4 * 1350, !found, 1), "found {found}, {} under way", merger.old_under_way);
                }
                if let Ok(Ok(first)) = tokio::time::timeout(Duration::from_millis(5), merger.done_rx.recv_async()).await {
                    merger.settle(&mut table, Some(first)).await;
                    rounds += 1;
                }
            }
            // The table is read anew as often as merges end and fail, and not
            // where there is nothing of that.
            merger.settle(&mut table, None).await;
            assert!(merger.read_anew >= rounds && merger.read_anew <= metrics.merge_failures.load(Relaxed), "{} times, {rounds} rounds", merger.read_anew);
            // Nor once the table is being closed, or a compactor stops.
            let (read, failures) = (merger.read_anew, metrics.merge_failures.load(Relaxed));
            while merger.done_rx.is_empty() {
                assert!(began.elapsed() < Duration::from_secs(60), "the merges are not tried again");
                merger.plan(&mut table).await;
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            match found {
                true => merger.stops = true,
                false => merger.leave(),
            }
            merger.settle(&mut table, None).await;
            assert!(metrics.merge_failures.load(Relaxed) > failures && merger.read_anew == read, "{} times", merger.read_anew - read);
            let said = |what: &str| merger.told.iter().filter(|said| said.contains(what)).count();
            assert_eq!((said("told to send again"), said("have caught up"), said("are behind"), metrics.old_merges.load(Relaxed)), (usize::from(!found), 0, 1, 0), "{:?}", merger.told);
            drop(merger);
            assert_eq!((waiting(), behind.refuses(), metrics.tables_behind.load(Relaxed), metrics.tables_refused_behind.load(Relaxed)), (0, false, 0, 0));
        }
    }

    /// The rows of a day fall due at one moment, when one row comes that is
    /// dated ahead of them. They are more than may wait, and no sender is told
    /// to send again for them at any plan while merge after merge brings them
    /// down, though that takes longer than they may stay as many. Where
    /// nothing is merged they are told so when that is over.
    #[tokio::test]
    async fn rows_that_fall_due_at_one_moment_are_held_against_no_sender_while_they_are_merged() {
        const MARK: u64 = 2_000_000_000;
        for (merged, after) in [(true, Duration::from_secs(2)), (false, Duration::from_secs(2)), (false, Duration::from_secs_f64(crate::behind::REFUSED_AFTER_SECS))] {
            let store = Store { store: Arc::new(object_store::memory::InMemory::new()), prefix: String::new(), url: "memory:///ahead".to_string(), pointer: None, again: None };
            let mut table = Table::open_or_create(store.clone(), crate::iceberg::TableOptions::default()).await.unwrap();
            let file = |name: String, rows: u64, from: i64, to: i64| DataFile { path: store.url_for(&format!("data/{name}.parquet")), size: 420 << 20, rows, min_ts_ns: from, max_ts_ns: to, sorted: true, day: None, stats: None, index: None, index_blob: None };
            let at = |n: i64| 20_000 * DAY + n * 300_000_000_000;
            for n in 0..248 {
                table.append(&[file(format!("ab-{n:03}"), 10_000_000, at(n), at(n) + 999)], None).await.unwrap();
            }
            let metrics = Arc::new(Metrics::default());
            let mut cfg = for_due(1);
            cfg.policy = Policy { old_target_rows: 40_000_000, ..Policy::default() };
            let mut merger = Merger::new(cfg, store.clone(), Shape::Otel, false, metrics.clone(), None);
            let places = Places::new(1, 1);
            let held = places.old_taken().await;
            merger.share(&places);
            let behind = Behind::new("the table".into(), crate::behind::By::Server(1), 0, Refusal { from: MARK, after }, metrics.clone());
            merger.watched(behind.clone());
            merger.plan(&mut table).await;
            assert_eq!((metrics.old_rows_waiting.load(Relaxed), behind.refuses()), (0, false));
            table.append(&[file("ab-ahead".into(), 1, 20_003 * DAY, 20_003 * DAY)], None).await.unwrap();
            let before = Instant::now();
            merger.plan(&mut table).await;
            let due = Instant::now();
            assert_eq!((metrics.old_rows_waiting.load(Relaxed), behind.refuses()), (2_480_000_000, false));
            if !merged {
                // Whether it is long enough, or not, whenever it was looked at
                // since `began`.
                let mut refused = false;
                while !refused && before.elapsed() < Duration::from_secs(3) {
                    let began = Instant::now();
                    merger.plan(&mut table).await;
                    refused = behind.refuses();
                    assert!(if refused { before.elapsed() >= after } else { began.duration_since(due) < after }, "refused {refused} after {:?} of {after:?}", before.elapsed());
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                assert_eq!(refused, after < Duration::from_secs(3));
                continue;
            }
            // The files of one merge after another put together by hand, that
            // of the merge that is under way and waits for its place last.
            for n in (1..62).chain([0]) {
                let listed = table.list_files().await.unwrap();
                let of = |file: &LiveFile| (4 * n..4 * n + 4).any(|n| file.path.ends_with(&format!("/ab-{n:03}.parquet")));
                let taken: Vec<_> = table.manifests().iter().cloned().zip(listed.iter().map(|files| files.as_ref().clone())).filter(|(_, files)| files.iter().any(of)).collect();
                assert_eq!(taken.len(), 4);
                table.replace(&taken, &[file(format!("put-together-{n:03}"), 40_000_000, at(4 * n), at(4 * n + 3) + 999)]).await.unwrap();
                if metrics.old_rows_waiting.load(Relaxed) >= MARK {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
                merger.plan(&mut table).await;
                assert!(!behind.refuses(), "{} rows wait after {:?}", metrics.old_rows_waiting.load(Relaxed), before.elapsed());
            }
            assert!(before.elapsed() > after);
            drop(held);
            let first = tokio::time::timeout(Duration::from_secs(30), merger.done_rx.recv_async()).await.expect("the merge under way has its place").unwrap();
            merger.settle(&mut table, Some(first)).await;
            merger.plan(&mut table).await;
            assert_eq!((metrics.old_rows_waiting.load(Relaxed) + metrics.old_rows_failed.load(Relaxed), behind.refuses()), (0, false));
        }
    }

    /// A table whose files could not be listed is planned again without a
    /// commit or a merge that ends: there may be neither, in a table whose
    /// senders are told to send again. And not before its time: the store is
    /// not asked for the same again at every turn.
    #[tokio::test]
    async fn a_table_whose_files_could_not_be_listed_is_planned_again() {
        use object_store::ObjectStoreExt as _;
        let (store, mut table) = due("unlisted", 2).await;
        // A commit of another writer's, whose manifest is not there.
        let mut other = Table::open_or_create(store.clone(), crate::iceberg::TableOptions::default()).await.unwrap();
        let file = DataFile { path: store.url_for("data/cd-000.parquet"), size: 4096, rows: 60, min_ts_ns: 100 * DAY, max_ts_ns: 100 * DAY + 999, sorted: true, day: None, stats: None, index: None, index_blob: None };
        other.append(&[file], None).await.unwrap();
        let known: Vec<String> = table.manifests().iter().map(|manifest| manifest.path.clone()).collect();
        assert!(table.refresh().await.unwrap());
        let mut merger = Merger::new(for_due(1), store.clone(), Shape::Otel, false, Arc::new(Metrics::default()), None);
        merger.share(&Places::new(1, 1));
        let away = crate::merge::key_of(&store, &other.manifests().iter().find(|manifest| !known.contains(&manifest.path)).unwrap().path).unwrap();
        let bytes = store.store.get(&away).await.unwrap().bytes().await.unwrap();
        store.store.delete(&away).await.unwrap();
        for _ in 0..2 {
            let begun = Instant::now();
            merger.plan(&mut table).await;
            assert!(merger.idle() && merger.retry.is_some_and(|at| at >= begun + UNLISTED));
            tokio::time::sleep(UNLISTED).await;
            assert!(merger.due_again());
        }
        store.store.put(&away, bytes.into()).await.unwrap();
        merger.plan(&mut table).await;
        assert!(!merger.idle() && !merger.retry.is_some_and(|at| at <= Instant::now()));
    }

    /// A compactor whose table is another's to keep knows no more how much of
    /// it waits, and counts it no longer among those that are behind, nor the
    /// rows of its merges that failed.
    #[tokio::test]
    async fn a_table_that_a_compactor_no_longer_keeps_is_not_behind_here() {
        let (store, mut table) = due("handed-over", 3).await;
        let metrics = Arc::new(Metrics::default());
        let mut merger = Merger::new(for_due(1), store, Shape::Otel, false, metrics.clone(), None);
        merger.take(Scope::All, u64::MAX);
        merger.watched(Arc::new(Behind::said_after("the table".into(), crate::behind::By::Compactor(1), 1000, Refusal::NEVER, Duration::ZERO, metrics.clone())));
        merger.keeps(true);
        merger.plan(&mut table).await;
        assert_eq!(metrics.tables_behind.load(Relaxed), 1);
        let began = Instant::now();
        while metrics.old_rows_failed.load(Relaxed) == 0 {
            assert!(began.elapsed() < Duration::from_secs(60), "the merges do not fail");
            if let Ok(Ok(first)) = tokio::time::timeout(Duration::from_millis(5), merger.done_rx.recv_async()).await {
                merger.settle(&mut table, Some(first)).await;
            }
            merger.plan(&mut table).await;
        }
        assert_eq!(metrics.tables_behind.load(Relaxed), 1);
        merger.keeps(false);
        assert_eq!((metrics.tables_behind.load(Relaxed), metrics.old_rows_failed.load(Relaxed)), (0, 0));
    }

    /// All the tables of a server together have no more merges of old files
    /// at work than half of its processors, and one on fewer than four, behind
    /// or not. Told of fewer, those at work go on, and as many end as are too
    /// many before the next begins.
    #[tokio::test]
    async fn the_merges_of_old_files_of_all_tables_have_no_more_than_half_of_the_processors() {
        for (from, tables, cores, at_once) in [(1000, 1, 1.0, 1), (1000, 1, 2.0, 1), (1000, 1, 4.0, 2), (1000, 2, 1.0, 1), (1000, 2, 2.0, 1), (1000, 2, 4.0, 2), (1000, 3, 6.0, 3), (1000, 2, 16.0, 4), (0, 2, 2.0, 1), (0, 3, 4.0, 2), (0, 3, 16.0, 3)] {
            let metrics = Arc::new(Metrics::default());
            let places = Places::new(3, 4).catching_up_from(from);
            // There is no room beside the batches: a merge that has its place
            // waits there, as one that is at work.
            let short = crate::held::Held::new(1, metrics.clone(), || 1 << 30);
            places.held_to(&short);
            let mut mergers = Vec::new();
            for n in 0..tables {
                let (store, table) = due(&format!("table-{n}"), 6).await;
                let mut merger = Merger::new(for_due(4), store, Shape::Otel, false, metrics.clone(), None);
                merger.share(&places);
                (merger.cores, merger.busy_cores, merger.looked.0) = (cores, cores, Instant::now() + Duration::from_secs(3600));
                mergers.push((merger, table));
            }
            for _ in 0..2 {
                for (merger, table) in &mut mergers {
                    merger.plan(table).await;
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert_eq!(4 - places.old_jobs.available_permits(), at_once, "from {from}: {tables} tables on {cores} processors");
        }
        let at_work = Arc::new(AtWork::of(4));
        let one = || at_work.clone().one();
        let mut turns = Vec::new();
        for _ in 0..3 {
            turns.push(one().await.unwrap());
        }
        at_work.hold_to(1);
        let mut next = Box::pin(one());
        for _ in 0..3 {
            assert!(tokio::time::timeout(Duration::from_millis(20), next.as_mut()).await.is_err(), "{} at work", turns.len() + 1);
            turns.pop();
        }
        let next = tokio::time::timeout(Duration::from_secs(30), next).await.expect("nobody is at work").unwrap();
        at_work.hold_to(3);
        let two = [one().await.unwrap(), one().await.unwrap()];
        assert!(tokio::time::timeout(Duration::from_millis(20), one()).await.is_err());
        // Fewer, and as many again before one has ended.
        at_work.hold_to(1);
        at_work.hold_to(4);
        let last = one().await.unwrap();
        assert_eq!(at_work.turns.available_permits(), 0);
        drop((next, two, last));
        assert_eq!(at_work.turns.available_permits(), 4);
    }

    /// While a server catches up, the memory its merges of old files and
    /// folds leave is kept for the one whose turn it is: a fold that does not
    /// fit beside a merge would else never begin, with a smaller merge there
    /// to take what is left each time.
    #[tokio::test]
    async fn memory_is_kept_for_the_one_whose_turn_it_is_while_a_server_catches_up() {
        let (store, mut table) = due("turns", 4).await;
        let late = DataFile { path: store.url_for("data/late-ab-00.parquet"), size: 4096, rows: 120, min_ts_ns: 2 * DAY, max_ts_ns: 4 * DAY, sorted: true, day: None, stats: None, index: None, index_blob: None };
        table.append(&[late], None).await.unwrap();
        let fold = crate::fold::Fold { index: crate::engine::DEFAULT_INDEX.parse().unwrap(), parquet: Default::default(), day_rows: 0, room: crate::fold::room() };
        let cfg = for_due(4);
        let cfg = MergeConfig { policy: Policy { fold_late: true, ..cfg.policy }, fold: Some(fold), ..cfg };
        let mut merger = Merger::new(cfg.clone(), store.clone(), Shape::Otel, false, Arc::new(Metrics::default()), None);
        let places = Places::new(1, 4).catching_up_from(1000);
        let _held = places.old_jobs.clone().acquire_many_owned(4).await.unwrap();
        merger.share(&places);
        (merger.cores, merger.busy_cores, merger.looked.0) = (16.0, 16.0, Instant::now() + Duration::from_secs(3600));
        let under_way = |merger: &Merger| (merger.old_under_way - merger.folds_under_way, merger.folds_under_way);
        merger.plan(&mut table).await;
        assert!(under_way(&merger) == (1, 0) && places.catch_up.now());
        // Room for a second and a third merge, and not for the fold.
        let (one, fold) = (merger.old_need, 2 << 30);
        assert!(one > 0 && 3 * one < fold, "{one}");
        merger.old_budget = one + fold - 1;
        merger.plan(&mut table).await;
        assert_eq!((under_way(&merger), merger.put_off), ((1, 0), Some(fold)));
        // Nor is the table planned again before there is room for it.
        merger.looked_again = Instant::now() - AGAIN;
        assert!(!merger.due_again());
        merger.old_budget += 1;
        assert!(!merger.due_again());
        merger.looked_again = Instant::now() - AGAIN;
        assert!(merger.due_again());
        merger.plan(&mut table).await;
        assert_eq!(under_way(&merger), (1, 1));
        // Where nothing is kept for anyone, it is planned again as soon as the
        // least of what did not begin has room.
        drop(merger);
        let mut merger = Merger::new(cfg, store, Shape::Otel, false, Arc::new(Metrics::default()), None);
        let places = Places::new(1, 4);
        let _held = places.old_jobs.clone().acquire_many_owned(4).await.unwrap();
        merger.share(&places);
        (merger.cores, merger.busy_cores, merger.looked.0) = (16.0, 0.0, Instant::now() + Duration::from_secs(3600));
        merger.old_budget = one;
        merger.plan(&mut table).await;
        assert_eq!((under_way(&merger), merger.put_off), ((1, 0), Some(one)));
    }

    /// Merges of old files that have all ended, of four commits each, and
    /// what their table's merger is told next.
    struct Batch {
        store: Store,
        table: Table,
        merger: Merger,
        metrics: Arc<Metrics>,
        /// Of each, the names its sources' files end with and those of what
        /// it made.
        merges: Vec<([String; 4], Vec<String>)>,
    }

    /// The name of the file at `url`.
    fn name_of(url: &str) -> String {
        url.rsplit('/').next().unwrap().to_string()
    }

    impl Batch {
        async fn of(store: Store, merges: usize) -> Batch {
            let (mut table, cfg) = crate::merge::tests::old_files(&store, merges).await;
            let metrics = Arc::new(Metrics::default());
            let mut merger = Merger::new(cfg, store.clone(), Shape::Otel, false, metrics.clone(), None);
            // As a compactor makes them, all that are due at once.
            merger.take(Scope::All, 1 << 40);
            merger.keeps(true);
            merger.plan(&mut table).await;
            let began = Instant::now();
            while merger.done_rx.len() < merges {
                assert!(began.elapsed() < Duration::from_secs(120), "{} of the {merges} merges have ended", merger.done_rx.len());
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            // In the order of their commits.
            let mut ended: Vec<Finished> = merger.done_rx.drain().collect();
            let names = |task: &Task| -> [String; 4] { task.manifests.iter().flat_map(|(_, files)| files).map(|file| name_of(&file.path)).collect::<Vec<_>>().try_into().unwrap() };
            ended.sort_by_key(|(task, ..)| names(task));
            let made = |ended: &Finished| ended.2.as_ref().unwrap().iter().map(|merged| name_of(&merged.file.path)).collect();
            let merges = ended.iter().map(|ended| (names(&ended.0), made(ended))).collect();
            for ended in ended {
                merger.done_tx.send(ended).unwrap();
            }
            Batch { store, table, merger, metrics, merges }
        }

        /// Another writer takes a commit of each of these merges out of the
        /// table, and puts its rows there in a file of its own.
        async fn loses(&self, merges: &[usize]) {
            let files: Vec<&str> = merges.iter().map(|&merge| self.merges[merge].0[1].as_str()).collect();
            crate::merge::tests::written_again_by_another(&self.store, &files).await;
        }

        /// The files the newest version names, in the order of their names,
        /// and their rows.
        async fn holds(&self) -> (Vec<String>, u64) {
            let mut table = Table::open(self.store.clone(), crate::iceberg::TableOptions::default()).await.unwrap().unwrap();
            let listed = table.list_files().await.unwrap();
            let mut names: Vec<String> = listed.iter().flat_map(|files| files.iter()).map(|file| name_of(&file.path)).collect();
            names.sort();
            (names, listed.iter().flat_map(|files| files.iter()).map(|file| file.rows).sum())
        }

        /// Those it is to name where the merges `lost` have each lost a
        /// commit to another writer, and all the others are in it.
        fn but(&self, lost: &[usize]) -> Vec<String> {
            let mut names = Vec::new();
            for (n, (sources, made)) in self.merges.iter().enumerate() {
                match lost.contains(&n) {
                    true => names.extend(sources.iter().enumerate().map(|(of, name)| if of == 1 { name.replace("ab-", "cd-") } else { name.clone() })),
                    false => names.extend(made.iter().cloned()),
                }
            }
            names.sort();
            names
        }
    }

    fn in_memory(name: &str) -> Store {
        Store { store: Arc::new(object_store::memory::InMemory::new()), prefix: name.to_string(), url: format!("memory:///{name}"), pointer: None, again: None }
    }

    /// Of merges that go to the table together the one that has lost a commit
    /// to another writer is refused alone: the others are put in, none of them
    /// is made again, and what is left of that one is free for the next plan.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn of_merges_put_in_together_one_that_has_lost_a_commit_is_refused_alone() {
        let mut all = Vec::new();
        for (merges, lost) in [(2, 0), (2, 1), (4, 2)] {
            let mut batch = Batch::of(in_memory(&format!("one-of-{merges}-lost-{lost}")), merges).await;
            batch.loses(&[lost]).await;
            batch.merger.settle(&mut batch.table, None).await;
            assert!(batch.merger.idle() && batch.merger.reading().is_empty());
            let [put_in, failed, changes] = [&batch.metrics.old_merges, &batch.metrics.merge_failures, &batch.metrics.merge_commits].map(|count| count.load(Relaxed));
            let holds = batch.holds().await == (batch.but(&[lost]), 4000 * merges as u64);
            // And once the wait of what failed is over, what is made again.
            tokio::time::sleep(batch.merger.waits() + Duration::from_millis(5)).await;
            batch.merger.plan(&mut batch.table).await;
            all.push((merges, put_in, failed, changes, holds, batch.merger.old_under_way));
        }
        let right = [(2, 1, 1, 1, true, 1), (2, 1, 1, 1, true, 1), (4, 3, 1, 1, true, 1)];
        assert_eq!(all, right, "so many merges, of which one has lost a commit: those put in, those that failed, the changes of the table, whether it holds what it is to, and the merges begun after that");
    }

    /// The tries at which the merges of the table at `url` are put in it are
    /// held, from the next on.
    fn tries_held(url: &str) -> crate::stops::Held {
        crate::stops::hold("merges put in the table", url, 1)
    }

    /// The table may refuse what is left of a batch as well, where another
    /// writer has taken a commit of one more merge meanwhile. Each time the
    /// others go on without that one too, and however often it happens there
    /// is no more than one try for each merge of the batch.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_batch_of_which_each_try_loses_one_more_is_tried_once_for_each_at_the_most() {
        for lose in [3, 4] {
            let mut batch = Batch::of(in_memory(&format!("one-more-{lose}")), 4).await;
            let (store, files) = (batch.store.clone(), batch.merges.iter().map(|(sources, _)| sources[1].clone()).collect::<Vec<_>>());
            let mut held = tries_held(&store.url);
            let settled = tokio::spawn(async move {
                batch.merger.settle(&mut batch.table, None).await;
                batch
            });
            for file in &files[..lose] {
                held.reached().await;
                crate::merge::tests::written_again_by_another(&store, &[file]).await;
                let next = tries_held(&store.url);
                assert_eq!(held.came(), 1);
                held = next;
            }
            if lose < 4 {
                held.reached().await;
            }
            // And none after that.
            let more = crate::stops::count("merges put in the table", &store.url);
            assert_eq!(held.came(), u64::from(lose < 4));
            held.let_go();
            let batch = tokio::time::timeout(Duration::from_secs(60), settled).await.expect("the batch is tried for good").unwrap();
            assert_eq!((held.came() + more.came(), batch.merger.done_rx.len()), (u64::from(lose < 4), 0));
            let counts = [&batch.metrics.old_merges, &batch.metrics.merge_failures, &batch.metrics.merge_commits].map(|count| count.load(Relaxed));
            assert_eq!(counts, [4 - lose as u64, lose as u64, u64::from(lose < 4)], "{lose} lost");
            assert_eq!(batch.holds().await, (batch.but(&(0..lose).collect::<Vec<_>>()), 16_000), "{lose} lost");
            assert!(batch.merger.told.len() == lose && batch.merger.told.iter().all(|said| said.contains("another writer has taken a commit of it") && !said.contains("tried again")), "{:?}", batch.merger.told);
        }
    }

    /// Every way in which a change that puts merges in the table can end, and
    /// how often it is tried. It is tried again without those that have lost
    /// a commit, and only where the table refused it for that: by then it is
    /// known that no try at it was made, one whose answer was lost among
    /// them. Where its answer was lost and it was made it is made, once. And
    /// where it failed otherwise, for its rows or for a table that is not
    /// there any more, every merge of it has failed and nothing is tried
    /// again. So it is where it is not known whether it was made, which is
    /// among the tests of folds.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_batch_is_tried_again_only_where_it_is_known_that_no_try_was_made() {
        use crate::catalog::{Catalog, Fate, TableName};
        /// What another writer does before the first change, and what while
        /// the answer to one is out.
        #[derive(Debug, Clone, Copy)]
        enum Does {
            Nothing,
            Takes(usize),
            Adds,
            Forgets,
        }
        use Does::{Adds, Forgets, Nothing, Takes};
        let none: &[usize] = &[];
        for (n, (merges, before, fate, meanwhile, tries, lost)) in [
            (2, Nothing, None, Nothing, 1, none),
            (2, Takes(0), None, Nothing, 2, &[0]),
            // The answer to the first is lost.
            (2, Nothing, Some(Fate::Done), Adds, 1, none),
            (2, Nothing, Some(Fate::NotDone), Adds, 1, none),
            (2, Nothing, Some(Fate::Late), Adds, 1, none),
            (2, Nothing, Some(Fate::NotAsked(0)), Takes(1), 2, &[1]),
            (2, Nothing, Some(Fate::NotDone), Takes(1), 2, &[1]),
            // And that to the second.
            (3, Takes(0), Some(Fate::Done), Adds, 2, &[0]),
            (3, Takes(0), Some(Fate::NotDone), Adds, 2, &[0]),
            (3, Takes(0), Some(Fate::NotDone), Takes(1), 3, &[0, 1]),
            // It says nothing of which merge it failed for.
            (2, Forgets, None, Nothing, 1, &[0, 1]),
        ]
        .into_iter()
        .enumerate()
        {
            let case = format!("{merges} merges, another {before:?}, the answer {fate:?}, meanwhile {meanwhile:?}");
            let (catalog, name) = (Catalog::memory(), TableName { namespace: "tests".to_string(), table: "batches".to_string() });
            let store = in_memory(&format!("tried-again-{n}-")).in_catalog(catalog.clone(), name.clone());
            let mut batch = Batch::of(store.clone(), merges).await;
            let files: Vec<String> = batch.merges.iter().map(|(sources, _)| sources[1].clone()).collect();
            let does = async |does: Does| match does {
                Nothing => {}
                Takes(merge) => crate::merge::tests::written_again_by_another(&store, &[&files[merge]]).await,
                Adds => {
                    let mut other = Table::open(store.clone(), crate::iceberg::TableOptions::default()).await.unwrap().unwrap();
                    let file = DataFile { path: store.url_for("data/ef-0.parquet"), size: 4096, rows: 1, min_ts_ns: 0, max_ts_ns: 999, sorted: true, day: None, stats: None, index: None, index_blob: None };
                    other.append(&[file], None).await.unwrap();
                }
                Forgets => assert!(catalog.forget(&name).await.unwrap()),
            };
            does(before).await;
            let tried = crate::stops::count("merges put in the table", &store.url);
            let answer = fate.map(|fate| catalog.lose_an_answer(fate));
            let others = async {
                if let Some(answer) = &answer {
                    answer.done().await;
                    does(meanwhile).await;
                    answer.over();
                }
            };
            tokio::time::timeout(Duration::from_secs(60), async { tokio::join!(batch.merger.settle(&mut batch.table, None), others) }).await.expect(&case);
            let counts = [&batch.metrics.old_merges, &batch.metrics.merge_failures, &batch.metrics.merge_commits].map(|count| count.load(Relaxed));
            let put_in = merges - lost.len();
            assert_eq!((tried.came(), counts), (tries, [put_in as u64, lost.len() as u64, u64::from(put_in > 0)]), "{case}: {:?}", batch.merger.told);
            if matches!(before, Forgets) {
                assert!(batch.merger.told.iter().all(|said| said.contains("no longer has the table tests.batches, which this program had at version")), "{:?}", batch.merger.told);
                continue;
            }
            let (mut names, rows) = batch.holds().await;
            let added = names.iter().filter(|name| name.starts_with("ef-")).count();
            names.retain(|name| !name.starts_with("ef-"));
            assert_eq!((names, rows, added), (batch.but(lost), 4000 * merges as u64 + added as u64, usize::from(fate.is_some() && matches!(meanwhile, Adds))), "{case}");
        }
        // A merge whose file does not hold its sources' rows is none that is
        // made. Put to the table with another it has both fail, and the
        // table is as it was.
        let mut batch = Batch::of(in_memory("tried-again-rows"), 2).await;
        let mut ended: Vec<Finished> = batch.merger.done_rx.drain().collect();
        ended[1].2.as_mut().unwrap()[0].file.rows -= 1;
        for ended in ended {
            batch.merger.done_tx.send(ended).unwrap();
        }
        let (tried, version) = (crate::stops::count("merges put in the table", &batch.store.url), batch.table.version());
        batch.merger.settle(&mut batch.table, None).await;
        assert_eq!((tried.came(), batch.metrics.merge_failures.load(Relaxed), batch.metrics.old_merges.load(Relaxed)), (1, 2, 0));
        assert!(!batch.table.refresh().await.unwrap() && batch.table.version() == version);
        assert!(batch.merger.told.iter().all(|said| said.contains("the files to add hold 7999 rows and the files they replace 8000")), "{:?}", batch.merger.told);
    }

    /// A merge under way is ended for a commit of its own that has left the
    /// table and for nothing else: not for a version that is only newer, of
    /// more rows or of none, nor for other commits that another writer has
    /// merged, listed anew or dropped. And of two under way the one that has
    /// lost a commit is ended alone, where a plan finds it out as well. The
    /// look asks neither the store nor the catalog.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_merge_under_way_is_ended_for_a_commit_of_its_own_and_for_nothing_else() {
        use crate::catalog::{Catalog, TableName};
        let catalog = Catalog::memory();
        let (store, watched) = crate::stops::Watched::over(&in_memory("of-its-own"));
        let store = store.in_catalog(catalog.clone(), TableName { namespace: "tests".to_string(), table: "looks".to_string() });
        // Three merges are due, and two begin.
        let (mut table, cfg) = crate::merge::tests::old_files(&store, 3).await;
        let metrics = Arc::new(Metrics::default());
        let mut merger = Merger::new(MergeConfig { old_jobs: 2, ..cfg }, store.clone(), Shape::Otel, false, metrics.clone(), None);
        merger.take(Scope::All, 1 << 40);
        merger.keeps(true);
        watched.answers.send_replace(false);
        merger.plan(&mut table).await;
        let began = Instant::now();
        while watched.reading() < 8 {
            assert!(began.elapsed() < Duration::from_secs(60), "the rows are not asked for");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let reading = merger.reading();
        assert_eq!((merger.old_under_way, reading.len()), (2, 8));
        let mut other = Table::open(store.clone(), crate::iceberg::TableOptions::default()).await.unwrap().unwrap();
        let there = |name: &str, rows| DataFile { path: store.url_for(&format!("data/{name}.parquet")), size: 4096, rows, min_ts_ns: 100 * DAY, max_ts_ns: 100 * DAY + 999, sorted: true, day: None, stats: None, index: None, index_blob: None };
        for does in ["rows come", "others are merged", "others are listed anew", "others are dropped", "no file changes"] {
            let listed = other.list_files().await.unwrap();
            let free: Vec<(ManifestRef, Vec<LiveFile>)> = other.manifests().iter().cloned().zip(listed.iter().map(|files| files.to_vec())).filter(|(manifest, _)| !reading.contains(&manifest.path)).collect();
            match does {
                "rows come" => drop(other.append(&[there("ef-0", 10)], None).await.unwrap()),
                "others are merged" => drop(other.replace(&free[..2], &[there("ef-1", 2000)]).await.unwrap()),
                "others are listed anew" => assert!(other.regather(&[free[0].0.clone(), free[1].0.clone()], 10, &|_| false).await.unwrap().is_some()),
                "others are dropped" => drop(other.drop_files(&free[..1]).await.unwrap()),
                _ => assert!(other.set_retention(crate::iceberg::Retention::For(Duration::from_secs(1 << 40))).await.unwrap()),
            }
            assert!(table.refresh().await.unwrap(), "{does}");
            let before = (watched.asked(), catalog.asked.load(Relaxed));
            merger.settle(&mut table, None).await;
            assert_eq!((watched.asked(), catalog.asked.load(Relaxed)), before, "{does}: what a look asks for");
            merger.plan(&mut table).await;
            tokio::time::sleep(Duration::from_millis(20)).await;
            assert_eq!((merger.done_rx.len(), merger.old_under_way, watched.reading(), merger.reading() == reading), (0, 2, 8, true), "{does}");
        }
        // Then one of the two loses a commit, and a plan is what comes next.
        crate::merge::tests::written_again_by_another(&store, &["ab-00-000001.parquet"]).await;
        assert!(table.refresh().await.unwrap());
        merger.plan(&mut table).await;
        let ended = tokio::time::timeout(crate::stops::ENDS_WITHIN, merger.done_rx.recv_async()).await.expect("the merge goes on").unwrap();
        assert!(ended.2.as_ref().is_err_and(|err| err.is::<Overtaken>()) && ended.0.manifests.len() == 4);
        merger.settle(&mut table, Some(ended)).await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!((merger.done_rx.len(), merger.old_under_way, watched.reading(), metrics.merges_overtaken.load(Relaxed)), (0, 1, 4, 1));
        watched.answers.send_replace(true);
        merger.drain_all(&mut table).await;
        assert_eq!([&metrics.old_merges, &metrics.merge_failures, &metrics.merges_overtaken].map(|count| count.load(Relaxed)), [1, 0, 1], "{:?}", merger.told);
    }

    /// A table read at a version that does not name the commits of a merge
    /// under way yet. They have not gone, and the merge goes on: at the look at
    /// that version, at a plan by it, and at every plan after the table is at
    /// its newest again. A catalog that is read from a copy of its database,
    /// and the copy behind what was written, does not lead there: the table
    /// stays at the version it has.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_merge_under_way_goes_on_when_the_table_is_read_at_a_version_from_before_its_commits() {
        use crate::catalog::{Catalog, TableName};
        let (catalog, name) = (Catalog::memory(), TableName { namespace: "tests".to_string(), table: "behind".to_string() });
        let (store, watched) = crate::stops::Watched::over(&in_memory("copy-behind"));
        let store = store.in_catalog(catalog.clone(), name.clone());
        // The version with nothing in it but one commit, of rows of the day
        // that is left as it is.
        let there = DataFile { path: store.url_for("data/ef-0.parquet"), size: 4096, rows: 10, min_ts_ns: 100 * DAY, max_ts_ns: 100 * DAY + 999, sorted: true, day: None, stats: None, index: None, index_blob: None };
        let mut first = Table::open_or_create(store.clone(), crate::iceberg::TableOptions::default()).await.unwrap();
        first.append(&[there], None).await.unwrap();
        let (before, version) = (catalog.current(&name).await.unwrap(), first.version());
        let (mut table, cfg) = crate::merge::tests::old_files(&store, 1).await;
        let (newest, metrics) = (table.version(), Arc::new(Metrics::default()));
        let mut merger = Merger::new(cfg, store.clone(), Shape::Otel, false, metrics.clone(), None);
        merger.take(Scope::All, 1 << 40);
        merger.keeps(true);
        watched.answers.send_replace(false);
        merger.plan(&mut table).await;
        let began = Instant::now();
        while watched.reading() < 4 {
            assert!(began.elapsed() < Duration::from_secs(60), "the rows are not asked for");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        // Nothing is committed by the older version, and the table is not
        // read at it.
        catalog.answer_with(before);
        assert!(table.expire(crate::metrics::unix_ms() as i64).await.unwrap_err().is::<crate::iceberg::SetBack>());
        assert!(table.refresh().await.unwrap_err().is::<crate::iceberg::SetBack>());
        assert_eq!(table.version(), newest);
        // This one is at that version still.
        assert_eq!((first.version(), first.manifests().len()), (version, 1));
        let mut looks = Vec::new();
        for look in ["at the older version", "while the catalog names the older version", "at the newest again", "and once more"] {
            let table = if look == "at the older version" { &mut first } else { &mut table };
            merger.settle(table, None).await;
            merger.plan(table).await;
            tokio::time::sleep(Duration::from_millis(50)).await;
            looks.push((merger.done_rx.len(), metrics.merges_overtaken.load(Relaxed)));
            if look.starts_with("while") {
                catalog.answer_with(None);
            }
        }
        assert!(!table.refresh().await.unwrap());
        assert_eq!(looks, [(0, 0); 4], "merges that have ended, and those said to be overtaken: {:?}", merger.told);
        assert_eq!((table.version(), merger.old_under_way, watched.reading()), (newest, 1, 4));
        watched.answers.send_replace(true);
        merger.drain_all(&mut table).await;
        assert_eq!([&metrics.old_merges, &metrics.merge_failures, &metrics.merges_overtaken].map(|count| count.load(Relaxed)), [1, 0, 0], "{:?}", merger.told);
    }

    /// A merge is ended for a commit that another writer took, and then the
    /// table is at a version from before that, where the commit stands. What
    /// was said of the merge that has ended is not said of the next one of the
    /// same commits: that is under way until a look at a version that does not
    /// name them all.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_merge_is_not_ended_for_what_was_said_of_the_one_before_it() {
        let (store, watched) = crate::stops::Watched::over(&in_memory("said-of-another"));
        let (mut table, cfg) = crate::merge::tests::old_files(&store, 1).await;
        let mut before = Table::open(store.clone(), crate::iceberg::TableOptions::default()).await.unwrap().unwrap();
        let metrics = Arc::new(Metrics::default());
        let mut merger = Merger::new(cfg, store.clone(), Shape::Otel, false, metrics.clone(), None);
        merger.take(Scope::All, 1 << 40);
        merger.keeps(true);
        watched.answers.send_replace(false);
        merger.plan(&mut table).await;
        assert_eq!(merger.old_under_way, 1);
        crate::merge::tests::written_again_by_another(&store, &["ab-00-000001.parquet"]).await;
        assert!(table.refresh().await.unwrap() && table.version() > before.version());
        for overtaken in [1, 2] {
            merger.settle(&mut table, None).await;
            let ended = tokio::time::timeout(crate::stops::ENDS_WITHIN, merger.done_rx.recv_async()).await.expect("the merge goes on").unwrap();
            assert!(ended.2.as_ref().is_err_and(|err| err.is::<Overtaken>()));
            merger.settle(&mut table, Some(ended)).await;
            assert_eq!((merger.old_under_way, metrics.merges_overtaken.load(Relaxed)), (0, overtaken));
            // By the older version the same merge is due.
            merger.plan(&mut before).await;
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert_eq!((merger.old_under_way, merger.done_rx.len()), (1, 0), "the merges under way, and those of them that have ended");
        }
    }

    /// What is counted once merges are in the table is counted of those that
    /// are, each by its own kind, and what did not go in is one failure.
    #[tokio::test]
    async fn of_a_batch_that_loses_one_the_others_are_counted_each_by_its_kind() {
        // [merges, rows_merged, old_merges, old_rows_merged, folds, fold_rows,
        // fold_files], of a merge of fresh commits, one of old files and a fold.
        let each = [[1, 1350, 0, 0, 0, 0, 0], [0, 0, 1, 1350, 0, 0, 0], [0, 0, 0, 0, 1, 1350, 2]];
        for lost in [None, Some(0), Some(1), Some(2)] {
            let (store, mut table) = due(&format!("kinds-{lost:?}"), 3).await;
            let metrics = Arc::new(Metrics::default());
            let mut merger = Merger::new(for_due(2), store.clone(), Shape::Otel, false, metrics.clone(), None);
            (merger.under_way, merger.old_under_way, merger.folds_under_way) = (3, 2, 1);
            let listed = table.list_files().await.unwrap();
            let commits: Vec<(ManifestRef, Vec<LiveFile>)> = table.manifests().iter().cloned().zip(listed.iter().map(|files| files.to_vec())).collect();
            for (n, rows) in [vec![1350], vec![1350], vec![900, 450]].into_iter().enumerate() {
                let manifests = commits[3 * n..3 * (n + 1)].to_vec();
                let outputs = vec![manifests.iter().flat_map(|(_, files)| files.clone()).collect()];
                let made = |(part, rows): (usize, u64)| Merged {
                    file: DataFile { path: store.url_for(&format!("data/made-{n}-{part}.parquet")), size: 8192, rows, min_ts_ns: n as i64, max_ts_ns: n as i64 + 999, sorted: true, day: None, stats: None, index: None, index_blob: None },
                    sources: 3,
                    from_memory: 0,
                    index_bytes: 0,
                    terms: 0,
                    fetch_ns: 0,
                    splice_ns: 0,
                    again_rows: 0,
                    index_ns: 0,
                    index_wait_ns: 0,
                    index_pour_ns: 0,
                    store_ns: 0,
                };
                let files = rows.into_iter().enumerate().map(made).collect();
                merger.done_tx.send((Task { manifests, outputs, old: n > 0, fold: n == 2, bound: true }, 0, Ok(files), None)).unwrap();
            }
            if let Some(lost) = lost {
                let mut other = Table::open(store.clone(), crate::iceberg::TableOptions::default()).await.unwrap().unwrap();
                other.drop_files(&commits[3 * lost + 2..3 * lost + 3]).await.unwrap();
            }
            merger.settle(&mut table, None).await;
            let counts = [&metrics.merges, &metrics.rows_merged, &metrics.old_merges, &metrics.old_rows_merged, &metrics.folds, &metrics.fold_rows, &metrics.fold_files].map(|count| count.load(Relaxed));
            let mut right = [0; 7];
            for (n, counts) in each.iter().enumerate().filter(|(n, _)| Some(*n) != lost) {
                assert!(!merger.after.contains_key(&commits[3 * n].0.path));
                right.iter_mut().zip(counts).for_each(|(sum, count)| *sum += count);
            }
            assert_eq!(counts, right, "{lost:?} lost");
            let one = u64::from(lost.is_some());
            assert_eq!([&metrics.merge_commits, &metrics.merges_bound_by_bytes, &metrics.merge_failures].map(|count| count.load(Relaxed)), [1, 3 - one, one], "{lost:?} lost");
            assert_eq!((merger.failing(), merger.after.len()), (vec![(1, 1); one as usize], 3 * one as usize), "{lost:?} lost");
        }
    }

    /// Merges of which none has lost a commit are put in by the one change
    /// they always were, which asks the store and the catalog for no more
    /// than it did, but for the list of the table's files: whether a later
    /// version was made than this program has had.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_batch_that_has_lost_nothing_is_put_in_by_one_change() {
        use crate::catalog::{Catalog, TableName};
        let catalog = Catalog::memory();
        let (store, watched) = crate::stops::Watched::over(&in_memory("nothing-lost"));
        let mut batch = Batch::of(store.in_catalog(catalog.clone(), TableName { namespace: "tests".to_string(), table: "batches".to_string() }), 4).await;
        let tried = crate::stops::count("merges put in the table", &batch.store.url);
        let before = (watched.asked(), catalog.asked.load(Relaxed));
        batch.merger.settle(&mut batch.table, None).await;
        let asked = (watched.asked() - before.0, catalog.asked.load(Relaxed) - before.1);
        assert_eq!((tried.came(), batch.metrics.old_merges.load(Relaxed), batch.metrics.merge_commits.load(Relaxed), batch.metrics.merge_failures.load(Relaxed)), (1, 4, 1, 0));
        assert_eq!(asked, (6, 2), "requests of the store and of the catalog");
        assert_eq!(batch.holds().await, (batch.but(&[]), 16_000));
    }

    /// Of two tables of a process that plan at the same moment, with nothing
    /// under way, one begins the merge that is let through whatever it
    /// needs, and the other's waits for it. The first is held once its
    /// merge has been let through and before it is begun, and the second
    /// plans meanwhile.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn of_two_tables_that_plan_at_once_one_begins_the_merge_let_through_whatever_it_needs() {
        let places = Places::new(1, 2);
        let _held = places.old_jobs.clone().acquire_many_owned(2).await.unwrap();
        let of = |store: Store| {
            let mut merger = Merger::new(for_due(1), store, Shape::Otel, false, Arc::new(Metrics::default()), None);
            merger.share(&places);
            // No two merges have room together.
            merger.old_budget = 1;
            merger
        };
        let ((store, mut table), (other_store, mut other_table)) = (due("at-once-a", 1).await, due("at-once-b", 1).await);
        let (mut merger, mut other) = (of(store), of(other_store));
        let through = crate::stops::hold("let through", "memory:///at-once-a", 1);
        let first = tokio::spawn(async move {
            merger.plan(&mut table).await;
            merger
        });
        through.reached().await;
        other.plan(&mut other_table).await;
        through.let_go();
        let merger = first.await.unwrap();
        let need = merger.old_need;
        assert!(need > 0 && other.put_off.is_none_or(|put_off| put_off == need), "{need} {:?}", other.put_off);
        assert_eq!((merger.old_under_way, other.old_under_way, places.old_need()), (1, 0, need), "merges begun in each of the two tables, and what they need together where one needs {need}");
    }

    /// Whoever takes memory at the same moment, what they have together is
    /// never more than the rule lets through: what one alone was let have
    /// whatever it needs, or else no more than there is.
    #[test]
    fn what_is_taken_at_once_is_never_more_than_is_let_through() {
        const MOST: u64 = 1000;
        const ALONE: u64 = 5000;
        let all = Arc::new(AtomicU64::new(0));
        let began = std::sync::Barrier::new(8);
        std::thread::scope(|scope| {
            for n in 0..8u64 {
                let (all, began) = (&all, &began);
                scope.spawn(move || {
                    let need = if n == 0 { ALONE } else { 100 * n };
                    let mut left = 20_000;
                    began.wait();
                    while left > 0 {
                        let Some(memory) = Memory::taken(all, need, MOST) else {
                            std::thread::yield_now();
                            continue;
                        };
                        let now = all.load(Relaxed);
                        assert!(if n == 0 { now == ALONE } else { (need..=MOST).contains(&now) }, "{now} taken together, with {need} of it here");
                        left -= 1;
                        drop(memory);
                    }
                });
            }
        });
        assert_eq!(all.load(Relaxed), 0);
    }

    /// Two, three and eight tables that plan at the same moment, each on a
    /// thread of its own and round after round: as many merges begin as have
    /// room together, no more memory is counted at any moment than they need,
    /// and none once they have been given up.
    #[test]
    fn tables_that_plan_at_once_begin_as_many_merges_as_have_memory_together() {
        const ROUNDS: usize = 300;
        let of = |places: &Places, store: Store| {
            let mut merger = Merger::new(for_due(1), store, Shape::Otel, false, Arc::new(Metrics::default()), None);
            merger.share(places);
            merger
        };
        let runtime = || tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        // What the one merge of each table needs is the same.
        let need = runtime().block_on(async {
            let (store, mut table) = due("planned-alone", 1).await;
            let mut merger = of(&Places::new(1, 1), store);
            merger.plan(&mut table).await;
            merger.old_need
        });
        assert!(need > 0);
        for (tables, begin) in [(2usize, 1u64), (3, 2), (8, 4)] {
            let places = Places::new(1, 8);
            // They wait for their places until they are given up.
            let _held = places.old_jobs.clone().try_acquire_many_owned(8).unwrap();
            let (barrier, begun, over) = (std::sync::Barrier::new(tables), AtomicU64::new(0), std::sync::atomic::AtomicBool::new(false));
            let most = std::thread::scope(|scope| {
                let watching = scope.spawn(|| {
                    let mut most = 0;
                    while !over.load(Relaxed) {
                        most = places.old_need().max(most);
                    }
                    most
                });
                let threads: Vec<_> = (0..tables)
                    .map(|n| {
                        let (places, barrier, begun, of, runtime) = (&places, &barrier, &begun, &of, &runtime);
                        scope.spawn(move || {
                            runtime().block_on(async {
                                let (store, mut table) = due(&format!("planned-at-once-{tables}-{n}"), 1).await;
                                let mut merger = of(places, store);
                                merger.old_budget = begin * need + need / 2;
                                merger.leave();
                                for round in 0..ROUNDS {
                                    barrier.wait();
                                    merger.plan(&mut table).await;
                                    begun.fetch_add(merger.old_under_way as u64, Relaxed);
                                    barrier.wait();
                                    assert_eq!((begun.load(Relaxed), places.old_need()), (begin, begin * need), "round {round} of {tables} tables");
                                    barrier.wait();
                                    merger.drain_all(&mut table).await;
                                    begun.store(0, Relaxed);
                                    barrier.wait();
                                    assert_eq!(places.old_need(), 0, "round {round} of {tables} tables");
                                }
                            })
                        })
                    })
                    .collect();
                let ended: Vec<_> = threads.into_iter().map(|thread| thread.join()).collect();
                over.store(true, Relaxed);
                assert!(ended.iter().all(|ended| ended.is_ok()));
                watching.join().unwrap()
            });
            // What they come to is looked at in each round: the watching
            // thread may have had no turn while any of it was counted.
            assert!(most <= begin * need, "{most} counted at one moment for {tables} tables, with room for {}", begin * need);
        }
    }

    /// A table that is let go says which merges it waits for, where that is
    /// more than a moment, and when they have ended. And a server that was
    /// told to stop begins none, which it would only wait for.
    #[tokio::test]
    async fn a_table_let_go_says_what_it_waits_for_and_a_server_that_leaves_begins_no_merge() {
        let store = Store { store: Arc::new(object_store::memory::InMemory::new()), prefix: String::new(), url: "memory:///waited-for".to_string(), pointer: None, again: None };
        let mut table = Table::open_or_create(store.clone(), crate::iceberg::TableOptions::default()).await.unwrap();
        // Their files are not there: a merge of them ends at once.
        for commit in 0..4i64 {
            let file = DataFile { path: store.url_for(&format!("data/gone-{commit}.parquet")), size: 4096, rows: 1000, min_ts_ns: commit * 1_000_000_000, max_ts_ns: commit * 1_000_000_000 + 999, sorted: true, day: None, stats: None, index: None, index_blob: None };
            table.append(&[file], None).await.unwrap();
        }
        let policy = Policy { merge_factor: 2, max_merge_factor: 4, ..Policy::default() };
        let cfg = MergeConfig { policy, jobs: 1, old_jobs: 1, fetches: 1, keep_bytes: 0, left_after: None, quiet: None, runtime: tokio::runtime::Handle::current(), fold: None };
        let metrics = Arc::new(Metrics::default());
        let mut merger = Merger::new(cfg, store, Shape::Otel, false, metrics.clone(), None);
        let places = Places::new(1, 1);
        merger.share(&places);
        // The merge has its place only once the wait has lasted.
        places.hold();
        merger.plan(&mut table).await;
        assert!(!merger.idle());
        let theirs = places.clone();
        tokio::spawn(async move {
            tokio::time::sleep(SAYS_AFTER * 2).await;
            theirs.give_back();
        });
        merger.drain(&mut table).await;
        let [waits, _failed, ended] = merger.told.as_slice() else { panic!("{:?}", merger.told) };
        assert!(waits.starts_with("the table at memory:///waited-for waits for 1 merge of 4000 rows to end"), "{waits}");
        assert!(ended.starts_with("the table at memory:///waited-for: the merges it waited for have ended, after 1."), "{ended}");
        // One that ends at once is no wait to speak of.
        merger.told.clear();
        tokio::time::sleep(merger.waits() + Duration::from_millis(5)).await;
        merger.plan(&mut table).await;
        assert!(!merger.idle());
        merger.drain(&mut table).await;
        assert!(merger.told.len() == 1 && !merger.told[0].contains("waits for"), "{:?}", merger.told);
        metrics.leaving.store(true, Relaxed);
        tokio::time::sleep(merger.waits() + Duration::from_millis(5)).await;
        merger.plan(&mut table).await;
        assert_eq!((merger.idle(), merger.plan_quiet(&mut table).await), (true, None), "a merge was begun by a server that is leaving");
        metrics.leaving.store(false, Relaxed);
        merger.plan(&mut table).await;
        assert!(!merger.idle());
        merger.drain(&mut table).await;
    }

    /// A merge that has its place begins once the server has room for what
    /// it needs beside all it holds, and what it needs is said meanwhile.
    #[tokio::test]
    async fn a_merge_begins_where_there_is_room_for_what_it_needs() {
        let store = Store { store: Arc::new(object_store::memory::InMemory::new()), prefix: String::new(), url: "memory:///no-room".to_string(), pointer: None, again: None };
        let mut table = Table::open_or_create(store.clone(), crate::iceberg::TableOptions::default()).await.unwrap();
        // Their files are not there: a merge of them ends as it begins.
        for commit in 0..2i64 {
            let file = DataFile { path: store.url_for(&format!("data/gone-{commit}.parquet")), size: 4096, rows: 1000, min_ts_ns: commit * 1_000_000_000, max_ts_ns: commit * 1_000_000_000 + 999, sorted: true, day: None, stats: None, index: None, index_blob: None };
            table.append(&[file], None).await.unwrap();
        }
        let policy = Policy { merge_factor: 2, max_merge_factor: 4, ..Policy::default() };
        let cfg = MergeConfig { policy, jobs: 1, old_jobs: 1, fetches: 1, keep_bytes: 0, left_after: None, quiet: None, runtime: tokio::runtime::Handle::current(), fold: None };
        let metrics = Arc::new(Metrics::default());
        let mut merger = Merger::new(cfg, store, Shape::Otel, false, metrics.clone(), None);
        let places = Places::new(1, 1);
        let (batches, asked) = (Arc::new(AtomicU64::new(1 << 40)), places.clone());
        let theirs = batches.clone();
        let held = crate::held::Held::new((1 << 40) + 1, metrics.clone(), move || theirs.load(Relaxed) + asked.need());
        places.held_to(&held);
        merger.share(&places);
        merger.plan(&mut table).await;
        tokio::time::sleep(ROOM_LOOK * 20).await;
        assert!(!merger.idle() && merger.done_rx.is_empty(), "a merge began where there is no room for it");
        let need = metrics.merge_need_bytes.load(Relaxed);
        assert!(need > 0 && places.need() == need);
        batches.store(0, Relaxed);
        let began = Instant::now();
        merger.drain(&mut table).await;
        assert!(merger.idle() && began.elapsed() < ROOM_WAIT / 2, "{:?}", began.elapsed());
        assert_eq!((places.need(), metrics.merge_need_bytes.load(Relaxed), metrics.merge_failures.load(Relaxed)), (0, 0, 1));
    }

    /// The files just committed are kept for their merge, the newest as far
    /// as there is room for such, and none where the server holds as much as
    /// it may of all: their merge reads them from the store.
    #[tokio::test]
    async fn files_are_kept_for_their_merge_where_the_server_has_room_for_them() {
        let store = Store { store: Arc::new(object_store::memory::InMemory::new()), prefix: String::new(), url: "memory:///kept".to_string(), pointer: None, again: None };
        let cfg = MergeConfig { policy: Policy::default(), jobs: 1, old_jobs: 1, fetches: 1, keep_bytes: 10, left_after: None, quiet: None, runtime: tokio::runtime::Handle::current(), fold: None };
        let metrics = Arc::new(Metrics::default());
        let mut merger = Merger::new(cfg, store, Shape::Otel, false, metrics.clone(), None);
        let rows = crate::room::tests::said_by_resources(Shape::Otel, b"a", 10, 10);
        let made = crate::parquet_out::encode(&rows, &crate::parquet_out::writer_properties(&Default::default(), Shape::Otel).unwrap(), 0, Vec::new()).unwrap();
        let metadata = made.metadata.clone();
        let keeps = |merger: &mut Merger, name: &str| {
            let tokens = crate::pipeline::BatchTokens::new(Vec::new(), 1, None);
            merger.keep(&mut [StoredFile { relative_path: name.to_string(), size: 4, index: None, index_tail: 0, index_blob: None, summary: None, metadata: metadata.clone(), rows: 10, min_ts_ns: 0, max_ts_ns: 0, day: None, tokens, kept: Some((Bytes::from_static(b"1234"), None)), waits: None }]);
            (merger.kept.len(), metrics.merge_held_bytes.load(Relaxed))
        };
        assert_eq!([keeps(&mut merger, "a"), keeps(&mut merger, "b"), keeps(&mut merger, "c")], [(1, 4), (2, 8), (2, 8)]);
        let others = Arc::new(AtomicU64::new(100));
        let theirs = others.clone();
        let held = crate::held::Held::new(100, metrics.clone(), move || theirs.load(Relaxed));
        let places = Places::new(1, 1);
        places.held_to(&held);
        merger.share(&places);
        assert_eq!(keeps(&mut merger, "d"), (2, 8));
        others.store(101, Relaxed);
        assert_eq!(keeps(&mut merger, "e"), (0, 0));
        others.store(100, Relaxed);
        assert_eq!(keeps(&mut merger, "f"), (1, 4));
    }

    /// What a compactor is owed is the keeper's to make once the compactor
    /// does not keep its table. It plans nothing then, so what it
    /// remembered of a merge that failed would be neither tried again nor
    /// forgotten, and one told to stop when it has nothing to do would
    /// never stop. A server's own merge that failed is the server's
    /// still, whoever keeps the table.
    #[tokio::test]
    async fn what_a_compactor_is_owed_goes_with_the_table_it_no_longer_keeps() {
        for (scope, whose) in [(Scope::All, "a compactor's"), (Scope::Own, "a server's")] {
            let store = Store { store: Arc::new(object_store::memory::InMemory::new()), prefix: String::new(), url: format!("memory:///owed/{}", whose.len()), pointer: None, again: None };
            let mut table = Table::open_or_create(store.clone(), crate::iceberg::TableOptions::default()).await.unwrap();
            // Four commits of one small file each, and none of the files
            // is there: their merge is due, and fails.
            for commit in 0..4i64 {
                let file = DataFile { path: store.url_for(&format!("data/gone-{commit}.parquet")), size: 4096, rows: 1000, min_ts_ns: commit * 1_000_000_000, max_ts_ns: commit * 1_000_000_000 + 999, sorted: true, day: None, stats: None, index: None, index_blob: None };
                table.append(&[file], None).await.unwrap();
            }
            let policy = Policy { merge_factor: 2, max_merge_factor: 4, ..Policy::default() };
            let cfg = MergeConfig { policy, jobs: 1, old_jobs: 1, fetches: 1, keep_bytes: 0, left_after: None, quiet: None, runtime: tokio::runtime::Handle::current(), fold: None };
            let metrics = Arc::new(Metrics::default());
            let mut merger = Merger::new(cfg, store, Shape::Otel, false, metrics.clone(), None);
            if scope != Scope::Own {
                merger.take(scope, 1 << 40);
            }
            merger.keeps(true);
            merger.plan(&mut table).await;
            merger.drain_all(&mut table).await;
            assert_eq!((merger.failing(), merger.owed().len()), (vec![(1, 1)], 1), "{whose}");
            // Keeping the table still, it owes what it owed.
            merger.keeps(true);
            assert_eq!(merger.owed().len(), 1, "{whose}");
            merger.keeps(false);
            let owed = usize::from(scope == Scope::Own);
            assert_eq!((merger.owed().len(), merger.failing().len()), (owed, owed), "{whose}");
            if scope != Scope::Own {
                assert_eq!((merger.waits(), metrics.merges_waiting_after_failure.load(Relaxed)), (Duration::ZERO, 0), "{whose}");
            }
            // And a merge that is under way when it stops keeping the
            // table, begun while the table was its own to keep: one that
            // fails for the first time, and for a compactor one that had
            // failed before. Then a merge under way as a compactor
            // stops, the table still its own to keep. Last, a merge under
            // way as the table is let go: closed by a server, handed over
            // by a compactor. The one merger stands for a compactor at
            // each of these ends in turn.
            for round in ["first", "again", "stopped", "let go"] {
                if matches!(round, "again" | "stopped") && scope == Scope::Own {
                    continue;
                }
                merger.keeps(true);
                tokio::time::sleep(merger.waits() + Duration::from_millis(5)).await;
                merger.plan(&mut table).await;
                assert!(!merger.idle(), "{whose}, {round}: no merge was begun");
                if round == "again" {
                    // Failed while it kept the table, and so owed; and
                    // then made again.
                    merger.drain_all(&mut table).await;
                    assert_eq!(merger.failing(), vec![(1, 1)], "{whose}");
                    tokio::time::sleep(merger.waits() + Duration::from_millis(5)).await;
                    merger.plan(&mut table).await;
                    assert!(!merger.idle(), "{whose}: the merge was not begun again");
                }
                match round {
                    // As a compactor does when it is told to stop.
                    "stopped" => merger.stop(&mut table).await,
                    "let go" => merger.leave(),
                    _ => {
                        merger.keeps(false);
                        if scope != Scope::Own {
                            assert!(merger.owed().is_empty(), "{whose}: it owes a merge the moment it does not keep the table");
                        }
                    }
                }
                merger.drain_all(&mut table).await;
                let said = merger.told.last().unwrap();
                let left = |why: &str| said.contains("is not tried again here") && said.contains(why) && said.contains("left to whoever plans them next") && !said.contains("tried again in");
                match (round, scope == Scope::Own) {
                    // The server's own, as it was: the same merge, and
                    // counted on.
                    ("let go", true) => {
                        assert_eq!(merger.failing(), vec![(3, 3)], "{whose}");
                        assert!(left("the table is being closed here"), "{said}");
                    }
                    (_, true) => {
                        assert_eq!(merger.failing(), vec![(2, 2)], "{whose}");
                        assert!(said.contains("is tried again in"), "{said}");
                    }
                    // Named in what is said of the table as the compactor
                    // goes, and tried again by nobody here.
                    ("stopped", false) => {
                        assert_eq!((merger.owed().len(), merger.failing()), (1, vec![(1, 1)]), "{whose}");
                        assert!(left("this compactor is stopping and begins nothing more"), "{said}");
                    }
                    // The same merge once more, as the table is let go.
                    ("let go", false) => {
                        assert_eq!((merger.owed().len(), merger.failing()), (1, vec![(2, 2)]), "{whose}");
                        assert!(left("this compactor is handing the table over"), "{said}");
                    }
                    (_, false) => {
                        assert_eq!((merger.owed().len(), merger.failing().len(), merger.waits(), metrics.merges_waiting_after_failure.load(Relaxed)), (0, 0, Duration::ZERO, 0), "{whose}");
                        assert!(left("this compactor does not keep the table now"), "{said}");
                    }
                }
            }
        }
    }

    /// A merge that failed waits half a second, twice as long after each
    /// time more and five minutes at the most; and the log says what it
    /// was, how many times it has failed and when it is tried next, and
    /// plainly, after five failures in the same way, that waiting does
    /// not mend it.
    #[test]
    fn a_failed_merge_waits_longer_each_time_and_the_log_says_so() {
        let waits: Vec<u128> = (1..=6).map(|failures| wait_after(failures).as_millis() / AFTER_FAILURE.as_millis()).collect();
        assert_eq!(waits, [1, 2, 4, 8, 16, 32]);
        assert_eq!((wait_after(0), wait_after(40), wait_after(u32::MAX)), (AFTER_FAILURE, AFTER_FAILURES_MOST, AFTER_FAILURES_MOST));
        assert_eq!(AFTER_FAILURES_MOST, Duration::from_secs(300));

        let not_there = || anyhow::Error::new(object_store::Error::NotFound { path: "data/a-7.parquet".into(), source: "no such file 7".into() }).context("reading a source");
        let refused = anyhow::Error::new(object_store::Error::Generic { store: "S3", source: "503 Slow Down".into() });
        assert_eq!(way_of(&not_there()), way_of(&not_there()));
        assert_ne!(way_of(&not_there()), way_of(&refused));
        // A store that pushes back is one way, whatever it says as it
        // does. A request it refuses for itself is another, and each kind
        // of refusal a way of its own.
        let said = |said: &str| anyhow::Error::new(object_store::Error::Generic { store: "S3", source: format!("Error performing PUT in 12ms - Server returned non-2xx status code: {said}").into() }).context("storing a merged file");
        let fault = anyhow::Error::new(object_store::Error::Generic { store: crate::faults::STORE, source: "a fault put in".into() });
        assert_eq!(way_of(&said("503 Service Unavailable: SlowDown")), "the store pushes back");
        assert_eq!((way_of(&said("429 Too Many Requests: ")), way_of(&fault)), (way_of(&said("500 Internal Server Error: ")), "the store pushes back".to_owned()));
        assert_eq!(way_of(&said("400 Bad Request: InvalidArgument")), "the store refuses the request: status 400");
        assert_eq!((way_of(&not_there()), way_of(&refused)), ("the store refuses the request: no such object".to_owned(), "the store refuses the request: of no kind its client names".to_owned()));
        assert_eq!(way_of(&anyhow::anyhow!("row group 12 of 40 is short")), way_of(&anyhow::anyhow!("row group 3 of 7 is short")));
        assert_ne!(way_of(&anyhow::anyhow!("row group 12 is short")), way_of(&anyhow::anyhow!("no room")));

        let tried = Tried { what: "a merge of old files", manifests: vec!["m1".into(), "m2".into()], old_rows: vec![8_000; 2], files: 4, rows: 16_000, first: "s3://b/t/data/a-7.parquet".into() };
        let failed = |failures, alike| Failed { merge: 1, failures, alike, way: way_of(&not_there()), old_rows: 8_000, not_before: Instant::now(), what: "a merge", first: String::new() };
        let first = said_of(&tried, "failed", &failed(1, 1), wait_after(1), &not_there());
        assert!(first.starts_with("a merge of old files failed, for the first time, and is tried again in 0.0 s; the table's other merges go on (4 files of 2 commits, 16000 rows, the first s3://b/t/data/a-7.parquet): reading a source"), "{first}");
        let third = said_of(&tried, "failed", &failed(3, 2), Duration::from_secs(2), &not_there());
        assert!(third.contains("failed, 3 times running, and is tried again in 2.0 s;") && !third.contains("mended"), "{third}");
        let plain = said_of(&tried, "failed", &failed(7, 5), Duration::from_secs(32), &not_there());
        assert!(plain.contains("failed, 7 times running and the last 5 in the same way (the store refuses the request: no such object): it will not go through until what it fails for is mended. It is tried again in 32.0 s, and every 300 s at the most;"), "{plain}");
        assert!(plain.ends_with("data/a-7.parquet not found: no such file 7") || plain.contains("no such file 7"), "{plain}");
        // A commit of it taken by another writer: it is not tried again
        // as it was. A commit of another merge taken: this one is.
        let unput = "could not put what it made in its sources' place";
        let taken = |manifest: &str| anyhow::Error::new(crate::iceberg::Taken(vec![manifest.to_owned()]));
        let lost = said_of(&tried, unput, &failed(1, 1), wait_after(1), &taken("m2"));
        assert!(lost.starts_with("a merge of old files could not put what it made in its sources' place: another writer has taken a commit of it out of the table, so it is not made again as it was. Its other commits are planned again in 0.0 s, with what is beside them then; the table's other merges go on (4 files of 2 commits,"), "{lost}");
        assert!(!lost.contains("tried again") && lost.ends_with("manifest m2 is no longer part of the table: another writer has replaced its files"), "{lost}");
        assert!(said_of(&tried, unput, &failed(3, 3), wait_after(3), &taken("m1")).contains("in its sources' place, 3 times running: another writer"));
        let beside = said_of(&tried, unput, &failed(1, 1), wait_after(1), &taken("m9"));
        assert!(beside.contains("in its sources' place, for the first time, and is tried again in 0.0 s;") && !beside.contains("not made again"), "{beside}");
        // A commit of another merge and one of this taken, out of the one
        // change that was to put both in the table: this one lost a
        // commit too, though the table missed the other's first.
        let both = said_of(&tried, unput, &failed(1, 1), wait_after(1), &anyhow::Error::new(crate::iceberg::Taken(vec!["m9".to_owned(), "m2".to_owned()])));
        assert!(both.contains("so it is not made again as it was") && both.ends_with("manifest m9 and 1 more are no longer part of the table: another writer has replaced their files"), "{both}");
    }

    /// What a refusal for one word's positions does to a table's bound on
    /// the bytes of a merge: it lowers it, and nothing else. One that
    /// lowers nothing is answered all the same where its merge's sources
    /// are past the bound in force, as those of a merge planned before the
    /// bound came down are: it is counted and said, and is no failure. One
    /// of a merge within the bound that lowers nothing, and one that does
    /// not say what its merge came to, are failures like any other and are
    /// not counted among the refusals. A bound does not come to nothing.
    /// What the server says of its tables follows each merger's, and is
    /// given back when the merger is gone. The least a table is held to
    /// is a byte here, which each merger is seen to have taken: as it is
    /// released it is the next test's.
    #[tokio::test]
    async fn a_refusal_for_positions_only_ever_lowers_a_tables_bound() {
        use crate::merge::POSITIONS_MOST;
        let _least = LeastHere::of(1);
        let cfg = |max_file_bytes: u64| MergeConfig { policy: Policy { max_file_bytes, ..Policy::default() }, jobs: 1, old_jobs: 1, fetches: 1, keep_bytes: 0, left_after: None, quiet: None, runtime: tokio::runtime::Handle::current(), fold: None };
        let (store, _) = crate::sink::tests::Sent::over(u64::MAX);
        let metrics = Arc::new(Metrics::default());
        let said = |metrics: &Metrics| (metrics.merges_refused_for_positions.load(Relaxed), metrics.merge_tables_bound_for_positions.load(Relaxed), metrics.merge_bound_for_positions_bytes.load(Relaxed));
        let tried = Tried { what: "a merge of old files", manifests: vec!["m1".to_owned(), "m2".to_owned()], old_rows: vec![8_000; 2], files: 4, rows: 16_000, first: "data/a.parquet".to_owned() };
        let refused = |positions: u64, bytes: u64| anyhow::Error::new(PastPositions { word: "n".to_owned(), positions, sources: 4, bytes });
        let mut merger = Merger::new(cfg(1000), store.clone(), Shape::Otel, false, metrics.clone(), None);
        assert_eq!((merger.least_for_positions, merger.bound_for_positions(), said(&metrics)), (1, None, (0, 0, 0)));
        // Twice what an index holds of the word, in a merge of 800 bytes:
        // half of them fit, and less an eighth that is 350.
        assert!(merger.hold(&tried, &refused(2 * POSITIONS_MOST, 800)));
        assert_eq!((merger.cfg.policy.max_file_bytes, merger.bound_for_positions(), said(&metrics)), (350, Some(350), (1, 1, 350)));
        let told = "a merge of old files is not made (4 files of 2 commits, 16000 rows, the first data/a.parquet): the positions of one term take more than four gigabytes: \"n\" would have 8589934590 bytes of them in the index of one file, which holds 4294967295 of one word (a merge of 4 files of 800 bytes stored). The merged files of this table have sources of 350 stored bytes at the most from here on (1000 until now), as `--merge-max-file-gib ";
        let ends = " and these commits are planned again within that. A file of half as much or more is left as it is, for good once its commit is gathered. Started again, this finds the bound again at the first such merge, which is refused before a row is read";
        assert!(matches!(merger.told.as_slice(), [said] if said.starts_with(told) && said.ends_with(ends)), "{:?}", merger.told);
        // Merges planned before the bound was lowered, whose 800 bytes are
        // past it: one that reckons more (799 bytes fit, 700 less an
        // eighth), and the same again, which reckons no lower. Neither
        // lowers anything and neither has failed.
        assert!(merger.hold(&tried, &refused(POSITIONS_MOST + 1, 800)));
        assert!(merger.hold(&tried, &refused(2 * POSITIONS_MOST, 800)));
        assert_eq!((merger.cfg.policy.max_file_bytes, merger.bound_for_positions(), said(&metrics), merger.told.len()), (350, Some(350), (3, 1, 350), 3));
        assert_eq!(
            merger.told[1],
            "a merge of old files is not made (4 files of 2 commits, 16000 rows, the first data/a.parquet): the positions of one term take more than four gigabytes: \"n\" would have 4294967296 bytes of them in the index of one file, which holds 4294967295 of one word (a merge of 4 files of 800 bytes stored). It was planned before the merged files of this table were held to sources of 350 stored bytes at the most, and its commits are planned again within that"
        );
        assert!(merger.told[2].ends_with("(a merge of 4 files of 800 bytes stored). It was planned before the merged files of this table were held to sources of 350 stored bytes at the most, and its commits are planned again within that"), "{:?}", merger.told);
        // One that does not say its bytes has failed.
        assert!(!merger.hold(&tried, &refused(2 * POSITIONS_MOST, 0)));
        assert_eq!((merger.cfg.policy.max_file_bytes, merger.bound_for_positions(), said(&metrics), merger.told.len()), (350, Some(350), (3, 1, 350), 3));
        // Seen through what a caller says around it. A failure that is not
        // this refusal is none of this, whatever its words.
        assert!(merger.hold(&tried, &refused(4 * POSITIONS_MOST, 800).context("a merge of old files")));
        assert!(!merger.hold(&tried, &anyhow::anyhow!("the positions of one term take more than four gigabytes")));
        assert_eq!((merger.cfg.policy.max_file_bytes, said(&metrics), merger.told.len()), (175, (4, 1, 175), 4));
        // Down to a byte and no further: a bound is never none. The same
        // merge again is of two bytes, past the bound, and was planned
        // before it; one of a byte is within it, lowers nothing and has
        // failed.
        assert!(merger.hold(&tried, &refused(u64::MAX, 2)));
        assert!(merger.hold(&tried, &refused(u64::MAX, 2)));
        assert!(!merger.hold(&tried, &refused(u64::MAX, 1)));
        assert_eq!((merger.cfg.policy.max_file_bytes, merger.bound_for_positions(), said(&metrics), merger.told.len()), (1, Some(1), (6, 1, 1), 6));
        assert!(merger.told.iter().all(|said| !said.contains("failed") && !said.contains("the least a table is held to")), "{:?}", merger.told);
        // A table with no bound takes the first one reckoned, and the
        // server's figures are the tables' together.
        let mut other = Merger::new(cfg(0), store.clone(), Shape::Otel, false, metrics.clone(), None);
        assert_eq!(other.least_for_positions, 1);
        assert!(other.hold(&tried, &refused(2 * POSITIONS_MOST, 800)));
        assert!(matches!(other.told.as_slice(), [said] if said.contains("350 stored bytes at the most from here on (no bound until now)")), "{:?}", other.told);
        assert_eq!((other.cfg.policy.max_file_bytes, said(&metrics)), (350, (7, 2, 351)));
        drop(merger);
        assert_eq!(said(&metrics), (7, 1, 350));
        drop(other);
        assert_eq!(said(&metrics), (7, 0, 0));
    }

    /// The least a refusal for one word's positions holds a table to, as it
    /// is released: a gibibyte. One that reckons less lowers the bound to
    /// that and says so; one met at it lowers nothing, and has failed where
    /// its merge was within it; a bound given by hand below it is not
    /// raised to it, nor lowered; and where there is no bound the first
    /// that is reckoned is taken, or the least where less is reckoned.
    #[tokio::test]
    async fn a_refusal_for_positions_lowers_a_bound_to_a_gibibyte_and_no_further() {
        use crate::merge::POSITIONS_MOST;
        const LEAST: u64 = 1 << 30;
        assert_eq!(POSITIONS_BOUND_LEAST, LEAST);
        // The decision by itself. Above the least a bound is lowered to
        // what is reckoned, and by nothing that is not lower.
        assert_eq!(lowered(5 * LEAST, 128 * LEAST, POSITIONS_BOUND_LEAST), Some(5 * LEAST));
        assert_eq!(lowered(LEAST + 1, LEAST + 2, POSITIONS_BOUND_LEAST), Some(LEAST + 1));
        assert_eq!((lowered(LEAST + 1, LEAST + 1, POSITIONS_BOUND_LEAST), lowered(LEAST + 2, LEAST + 1, POSITIONS_BOUND_LEAST)), (None, None));
        // Under the least it is lowered to the least.
        assert_eq!((lowered(LEAST, 128 * LEAST, POSITIONS_BOUND_LEAST), lowered(LEAST - 1, 128 * LEAST, POSITIONS_BOUND_LEAST), lowered(1, LEAST + 1, POSITIONS_BOUND_LEAST)), (Some(LEAST), Some(LEAST), Some(LEAST)));
        // At the least nothing lowers it.
        assert_eq!((lowered(LEAST, LEAST, POSITIONS_BOUND_LEAST), lowered(LEAST - 1, LEAST, POSITIONS_BOUND_LEAST), lowered(1, LEAST, POSITIONS_BOUND_LEAST)), (None, None, None));
        // A bound given by hand below the least is neither raised to it
        // nor lowered.
        assert_eq!((lowered(1, LEAST - 1, POSITIONS_BOUND_LEAST), lowered(LEAST - 2, LEAST - 1, POSITIONS_BOUND_LEAST), lowered(5 * LEAST, 1000, POSITIONS_BOUND_LEAST), lowered(350, 1000, POSITIONS_BOUND_LEAST)), (None, None, None, None));
        // No bound takes the first.
        assert_eq!((lowered(5 * LEAST, 0, POSITIONS_BOUND_LEAST), lowered(1, 0, POSITIONS_BOUND_LEAST)), (Some(5 * LEAST), Some(LEAST)));

        // A merger as it is released.
        let cfg = |max_file_bytes: u64| MergeConfig { policy: Policy { max_file_bytes, ..Policy::default() }, jobs: 1, old_jobs: 1, fetches: 1, keep_bytes: 0, left_after: None, quiet: None, runtime: tokio::runtime::Handle::current(), fold: None };
        let (store, _) = crate::sink::tests::Sent::over(u64::MAX);
        let metrics = Arc::new(Metrics::default());
        let said = |metrics: &Metrics| (metrics.merges_refused_for_positions.load(Relaxed), metrics.merge_tables_bound_for_positions.load(Relaxed), metrics.merge_bound_for_positions_bytes.load(Relaxed));
        let tried = Tried { what: "a merge of old files", manifests: vec!["m1".to_owned(), "m2".to_owned()], old_rows: vec![8_000; 2], files: 4, rows: 16_000, first: "data/a.parquet".to_owned() };
        let refused = |positions: u64, bytes: u64| anyhow::Error::new(PastPositions { word: "n".to_owned(), positions, sources: 4, bytes });
        let mut merger = Merger::new(cfg(128 * LEAST), store.clone(), Shape::Otel, false, metrics.clone(), None);
        assert_eq!(merger.least_for_positions, POSITIONS_BOUND_LEAST);
        // A merge of 800 bytes reckons 350: the table is held to the least.
        assert!(merger.hold(&tried, &refused(2 * POSITIONS_MOST, 800)));
        assert_eq!((merger.cfg.policy.max_file_bytes, merger.bound_for_positions(), said(&metrics)), (LEAST, Some(LEAST), (1, 1, LEAST)));
        let told = "(a merge of 4 files of 800 bytes stored). The merged files of this table have sources of 1073741824 stored bytes at the most from here on (137438953472 until now), as `--merge-max-file-gib 1` would hold them, and these commits are planned again within that. That is the least a table is held to for this, where 350 were reckoned: a merge refused within it has failed, as any other that fails. A file of half as much or more is left as it is, for good once its commit is gathered. Started again, this finds the bound again at the first such merge, which is refused before a row is read";
        assert!(matches!(merger.told.as_slice(), [said] if said.ends_with(told)), "{:?}", merger.told);
        // Planned again within it and refused again, of the same bytes or
        // of the least's own: that has failed, and is not answered here.
        assert!(!merger.hold(&tried, &refused(2 * POSITIONS_MOST, 800)));
        assert!(!merger.hold(&tried, &refused(2 * POSITIONS_MOST, LEAST)));
        assert_eq!((merger.cfg.policy.max_file_bytes, said(&metrics), merger.told.len()), (LEAST, (1, 1, LEAST), 1));
        // One of a byte more was planned before the bound came down.
        assert!(merger.hold(&tried, &refused(2 * POSITIONS_MOST, LEAST + 1)));
        assert_eq!((merger.cfg.policy.max_file_bytes, said(&metrics), merger.told.len()), (LEAST, (2, 1, LEAST), 2));
        assert!(merger.told[1].ends_with("It was planned before the merged files of this table were held to sources of 1073741824 stored bytes at the most, and its commits are planned again within that"), "{:?}", merger.told);
        drop(merger);

        // Given a bound by hand below the least: a refusal within it has
        // failed, and the bound stands as it was given.
        let mut by_hand = Merger::new(cfg(1000), store.clone(), Shape::Otel, false, metrics.clone(), None);
        assert!(!by_hand.hold(&tried, &refused(2 * POSITIONS_MOST, 800)));
        assert_eq!((by_hand.cfg.policy.max_file_bytes, by_hand.bound_for_positions(), said(&metrics), by_hand.told.len()), (1000, None, (2, 0, 0), 0));
        // What it is then said to have failed with ends with what was
        // reckoned for it, as it is given by hand: no other line says it
        // under such a bound. One that does not say its merge's bytes
        // reckons nothing, and a failure of another kind says none of this.
        by_hand.fail(&tried, "failed", &refused(2 * POSITIONS_MOST, 800));
        let reckoned = format!("(a merge of 4 files of 800 bytes stored). `--merge-max-file-gib {}` (350 bytes) was reckoned for this merge, under the least a table's bound is lowered to by itself: given that or less by hand, these commits are planned within it, and a file of half as much or more is left as it is", 350.0 / (1u64 << 30) as f64);
        assert!(matches!(by_hand.told.as_slice(), [said] if said.starts_with("a merge of old files failed, for the first time, and is tried again in ") && said.ends_with(&reckoned)), "{:?}", by_hand.told);
        let given: f64 = by_hand.told[0].split("`--merge-max-file-gib ").nth(1).unwrap().split('`').next().unwrap().parse().unwrap();
        assert_eq!(Policy::bytes_of_gib(given), 350);
        by_hand.fail(&tried, "failed", &refused(2 * POSITIONS_MOST, 0));
        by_hand.fail(&tried, "failed", &anyhow::anyhow!("the store is away"));
        assert!(matches!(by_hand.told.as_slice(), [_, unsaid, away] if unsaid.ends_with("which holds 4294967295 of one word (a merge of 4 files of 0 bytes stored)") && away.ends_with("the store is away")), "{:?}", by_hand.told);
        assert_eq!((by_hand.cfg.policy.max_file_bytes, by_hand.bound_for_positions(), said(&metrics)), (1000, None, (2, 0, 0)));
        // Given none: what is reckoned, here seven of the sixteen
        // gibibytes of which eight fit.
        let mut free = Merger::new(cfg(0), store.clone(), Shape::Otel, false, metrics.clone(), None);
        assert!(free.hold(&tried, &refused(2 * POSITIONS_MOST, 16 * LEAST)));
        assert_eq!((free.cfg.policy.max_file_bytes, free.bound_for_positions(), said(&metrics)), (7 * LEAST, Some(7 * LEAST), (3, 1, 7 * LEAST)));
        assert!(matches!(free.told.as_slice(), [said] if said.contains("(no bound until now), as `--merge-max-file-gib 7` would hold them, and these commits are planned again within that. A file of half as much")), "{:?}", free.told);
    }
}
