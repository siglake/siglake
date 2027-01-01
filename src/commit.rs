//! The committer: the one place the write path coordinates.
//!
//! Workers and uploads never touch the catalog. Finished files arrive here on
//! a channel, and every `interval` the committer folds whatever has arrived
//! into a single table commit. One commit carries every file from every
//! worker, so the commit rate is set by the clock, not by the ingest rate.

use std::sync::atomic::Ordering::{Relaxed, SeqCst};
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use tokio::runtime::Handle;
use tokio::task::JoinHandle;

use crate::aggregates::TableAggregates;
use crate::batch::{Partition, Shape};
use crate::iceberg::{ColumnStats, DataFile, IndexFile, NotKnown, SetBack, Table, TableOptions};
use crate::merger::{MergeConfig, Merger};
use crate::metrics::{unix_ms, Metrics};
use crate::sink::{Store, StoredFile};
use crate::upkeep::UpkeepConfig;

#[derive(Debug, Clone)]
pub struct CommitConfig {
    pub interval: Duration,
    /// Maintain an Iceberg table. When false, files are only counted.
    pub catalog: bool,
    /// Files are sorted by timestamp.
    pub sorted: bool,
    /// The table the files belong to.
    pub shape: Shape,
    /// How the table's files are divided.
    pub partition: Partition,
    /// Record each file's per-column sizes, counts and bounds in its
    /// manifest entry.
    pub column_stats: bool,
    /// Keep the table's aggregates current with every commit. Needs a
    /// summary from every file.
    pub aggregates: bool,
    /// The files' indexes hold every word and its positions.
    pub positions: bool,
    /// The files' indexes hold the values of the indexed columns as terms.
    pub fields: bool,
    /// The files' indexes list their rows by minute.
    pub minutes: bool,
    /// Whose attributes the files' indexes and keys hold.
    pub attributes: crate::index::Attributes,
    /// The whole of what the files' indexes hold, for a table this
    /// committer makes to say of itself.
    pub index: Option<crate::index::IndexSet>,
    /// See [`crate::iceberg::TableOptions::over_old`].
    pub over_old: bool,
    /// See [`crate::iceberg::TableOptions::from_older`].
    pub from_older: bool,
    /// Put the files of commits together into larger ones behind ingest.
    pub merge: Option<MergeConfig>,
    /// Take old versions of the table out of the store as it goes.
    pub upkeep: Option<UpkeepConfig>,
    /// The table has a compactor, which keeps it: this server never asks
    /// to, and so neither looks over the store nor lets rows go.
    pub compactor: bool,
    /// This server's name among the table's writers: its commits bear it,
    /// and the commits that bear it are the ones it merges.
    pub writer: Option<String>,
    /// This server's write-ahead log: each commit of rows says under its
    /// name which segments of the log it covers.
    pub log: Option<Log>,
    /// What the tables of one server have on their way together.
    pub sends: Arc<Sends>,
    /// The table is one of several of its server, which has the others to
    /// see to while this one is opened, and opens it again later where that
    /// fails, or, of the server's own table, ends its start. A server of one
    /// table has nothing to do before it is open: it waits for as long as
    /// something has the catalog locked.
    pub one_of_several: bool,
    /// The places for merges and for merges of old files that the tables
    /// of one server share ([`crate::engine::Shared`]). The merger's own,
    /// when `None`.
    pub merge_places: Option<crate::merger::Places>,
    /// What the table's merger tells how many rows wait for it.
    pub behind: Option<Arc<crate::behind::Behind>>,
}

/// A server's write-ahead log, as its commits go by it.
#[derive(Debug, Clone)]
pub struct Log {
    /// See [`crate::wal::log_name`].
    pub name: String,
    /// Where it lies, and beside it what the server remembers of requests
    /// ([`crate::seen`]).
    pub dir: std::path::PathBuf,
    /// Whether the server stops where the table bears another record of this
    /// log than its own ([`crate::iceberg::NotOurs`]), or goes on.
    pub stop_at_another: bool,
}

/// How long a server that stops waits at the most for the versions of its
/// tables that are on their way ([`Sends`]): for longer than a statement
/// waits for a lock in the catalog's database.
pub const STOP_WAITS: Duration = crate::catalog::LOCK_WAIT.saturating_add(Duration::from_secs(1));

/// The versions that a server has on their way to its tables, of all of them
/// together, and whether it sends any more.
///
/// A server that stops at one table's commit ends with those of the others
/// where they are. One that waits in the catalog's database is made there
/// after its server, and the next server stops at it in its turn: a stop for
/// each table. So none is sent once a stop is decided, and those that are out
/// have some seconds to come back: what they made is in the table before the
/// next start looks.
#[derive(Debug, Default)]
pub struct Sends {
    stopped: AtomicBool,
    out: tokio::sync::watch::Sender<usize>,
}

/// One that is on its way, until this is let go of.
pub(crate) struct Sending<'a>(&'a Sends);

impl Drop for Sending<'_> {
    fn drop(&mut self) {
        self.0.out.send_modify(|out| *out -= 1);
    }
}

impl Sends {
    /// Before a version is sent. Where the server stops this never comes
    /// back: nothing is sent, and the process ends.
    pub(crate) async fn one(&self) -> Sending<'_> {
        self.out.send_modify(|out| *out += 1);
        let sending = Sending(self);
        // Counted first and asked then, as a stop is said first and counts
        // then: one of the two sees the other.
        if self.stopped.load(SeqCst) {
            drop(sending);
            return std::future::pending().await;
        }
        sending
    }

    /// None is sent from here on, and those on their way are waited for, no
    /// longer than [`STOP_WAITS`]. How many there were, and how many of them
    /// are still out.
    async fn stop(&self) -> (usize, usize) {
        self.stopped.store(true, SeqCst);
        let mut out = self.out.subscribe();
        let were = *out.borrow_and_update();
        if were > 0 {
            eprintln!("new versions of the server's tables that are on their way: {were}. It waits for them for {} s at the most, and ends then", STOP_WAITS.as_secs());
        }
        let left = match tokio::time::timeout(STOP_WAITS, out.wait_for(|out| *out == 0)).await {
            Ok(_) => 0,
            Err(_) => *self.out.borrow(),
        };
        if left > 0 {
            eprintln!("not back by then: {left} of {were}. Where one is made after this, the next start says so and stops as well");
        }
        (were, left)
    }
}

/// The end of the process where it cannot go on, which has been said: where a
/// commit failed or waits for a log that has, where a log cannot be written,
/// and where a batch cannot be. With the status of any program that fails and
/// says why. As at once as
/// `std::process::abort` is: no thread goes on, and nothing runs that a
/// program does as it exits, which could wait for one that holds a lock. But
/// it is no signal and leaves no core, by which whoever runs the server would
/// take it for a crash.
pub(crate) fn end() -> ! {
    // SAFETY: it takes a number and does not come back.
    unsafe { libc::_exit(1) }
}

/// The files among `pending` whose batches are whole there, taken out of
/// it. `batch` gives a file's batch and how many files the batch was written
/// as. Every file of a batch goes into the table in one commit: its rows are
/// then in the table or in the write-ahead log, and never some of them in
/// both, which a server that stopped between two commits would read into
/// the table twice.
fn whole_batches<T>(pending: &mut Vec<T>, batch: impl Fn(&T) -> (usize, usize)) -> Vec<T> {
    let mut arrived: std::collections::HashMap<usize, usize> = std::collections::HashMap::new();
    for file in pending.iter() {
        *arrived.entry(batch(file).0).or_default() += 1;
    }
    let whole = |file: &T| {
        let (id, files) = batch(file);
        arrived[&id] >= files
    };
    if pending.iter().all(whole) {
        return std::mem::take(pending);
    }
    let (taken, waiting): (Vec<T>, Vec<T>) = std::mem::take(pending).into_iter().partition(whole);
    *pending = waiting;
    taken
}

/// For the test of a server that dies with a commit made and its write-ahead
/// log not yet let go of: `SIGLAKE_TEST_ABORT_AFTER_COMMITS=n` ends the
/// process there, after its n-th commit of rows.
fn abort_after_commits() -> Option<u64> {
    static AFTER: std::sync::OnceLock<Option<u64>> = std::sync::OnceLock::new();
    *AFTER.get_or_init(|| std::env::var("SIGLAKE_TEST_ABORT_AFTER_COMMITS").ok().and_then(|n| n.parse().ok()))
}

/// The longest a server spaces its commits out on a table many write to:
/// this many of its commit intervals.
pub const SLOWEST_PACE: u32 = 12;

/// The attempts a writer's commits may lose between two of them before it
/// waits longer for the next.
pub const LOSSES_BORNE: u64 = 2;

/// The wait before a writer's next commit, given the last wait and the
/// attempts its commits lost to other writers' since. Every commit is an
/// attempt at the table's next version, and a table gives out only so many
/// versions a second: past that the writers spend their time losing, one
/// attempt after another. A writer that lost more than [`LOSSES_BORNE`]
/// waits a quarter longer, and one that lost none a twentieth less, never
/// under its own `interval`. An attempt or two lost costs a fraction of a
/// second and is borne as it is: sixteen writers of one table lose one
/// commit's attempt in five at their own interval, and waiting longer for
/// that only made their rows later to ask about. A writer alone never loses
/// and never waits longer.
pub fn next_pace(pace: Duration, interval: Duration, lost: u64) -> Duration {
    if lost > LOSSES_BORNE {
        pace.mul_f64(1.25).min(interval * SLOWEST_PACE)
    } else if lost == 0 {
        pace.mul_f64(0.95).max(interval)
    } else {
        pace
    }
}

pub struct CommitterHandle {
    task: JoinHandle<Result<bool>>,
    /// What the table said of this server's write-ahead log as the
    /// committer opened it ([`crate::wal::record`]).
    logged: Option<String>,
    /// Said once the table is to be closed, see [`CommitterHandle::stops`].
    stops: Arc<AtomicBool>,
    /// See [`CommitterHandle::is_set_back`].
    set_back: Arc<AtomicBool>,
}

impl CommitterHandle {
    /// The table is to be closed. From here on the committer does not wait
    /// for a catalog that names an older version than it has: it commits
    /// nothing there, and ends with the rows in the log.
    pub fn stops(&self) {
        self.stops.store(true, Relaxed);
    }

    /// Whether the catalog named an older version of the table than the
    /// committer has, when it was last asked.
    pub fn is_set_back(&self) -> bool {
        self.set_back.load(Relaxed)
    }

    /// The log segments this server's last commit before this start put in
    /// the table, as the table records them.
    pub fn logged(&self) -> Option<&str> {
        self.logged.as_deref()
    }

    /// Wait for the committer to drain its input and make its last commit.
    /// Says whether its merger then waited, as it closed the table, for
    /// the table's uploads that nothing waits for any more
    /// ([`Merger::close`]): a server that merges has one, and a server
    /// that does not has nothing that waited.
    pub async fn join(self) -> Result<bool> {
        self.task.await?
    }
}

pub fn spawn_committer(
    rt: &Handle,
    cfg: CommitConfig,
    store: Option<Store>,
    files: flume::Receiver<StoredFile>,
    metrics: Arc<Metrics>,
) -> Result<CommitterHandle> {
    let stops = Arc::new(AtomicBool::new(false));
    let mut set_back = Arc::new(AtomicBool::new(false));
    // Open the table before taking any data, so a bad location fails at
    // startup and not after rows have been acknowledged.
    let mut table = match (&store, cfg.catalog) {
        (Some(store), true) => {
            let options = TableOptions { shape: cfg.shape, partition: cfg.partition, sorted: cfg.sorted, positions: cfg.positions, fields: cfg.fields, minutes: cfg.minutes, attributes: cfg.attributes, index: cfg.index, over_old: cfg.over_old, from_older: cfg.from_older };
            // Where the table is gone on with from an older version, or is made over an old one's files, some of the requests
            // that are remembered beside the log have their rows in what is no part of it, and are not to be answered for as
            // if it had them. One that is sent again to fill it is taken.
            let mut leaving = || {
                if let Some(log) = &cfg.log {
                    if crate::seen::forget(&log.dir)? > 0 {
                        eprintln!("the requests whose rows were committed are not remembered, since some of those rows leave the table or were in the old one: one that is sent again is taken again");
                    }
                }
                Ok(())
            };
            let mut table = match cfg.one_of_several {
                true => rt.block_on(Table::open_or_create_and(store.clone(), options, &mut leaving)),
                false => rt.block_on(Table::open_or_create_once_let(store.clone(), options, &mut leaving)),
            }?;
            // A reader takes the table's word for what its indexes hold.
            table.check_index(&options)?;
            eprintln!("iceberg table {} at metadata version {}, {} rows", store.url, table.version(), table.total_rows());
            // With upkeep, a snapshot leaves the metadata once another has
            // stood in its place for the grace period: only then may what
            // it alone named leave the store.
            table.keep_snapshots_for(cfg.upkeep.as_ref().map(|upkeep| upkeep.keep));
            table.write_as(cfg.writer.as_deref());
            table.sends_by(cfg.sends.clone());
            set_back = table.waits_until(stops.clone());
            Some(table)
        }
        _ => None,
    };
    // What the log is read back by is what each commit of rows then holds
    // the table to.
    let logged = match (&mut table, &cfg.log) {
        (Some(table), Some(log)) => {
            if !log.stop_at_another {
                table.goes_past_another_record();
            }
            table.commits_log(&log.name)
        }
        _ => None,
    };
    let task = rt.spawn(async move {
        let mut merger = match (&cfg.merge, &store, table.is_some()) {
            (Some(merge), Some(store), true) => {
                let mut merger = Merger::new(merge.clone(), store.clone(), cfg.shape, cfg.column_stats, metrics.clone(), cfg.writer.clone());
                if let Some(places) = &cfg.merge_places {
                    merger.share(places);
                }
                if let Some(behind) = &cfg.behind {
                    merger.watched(behind.clone());
                }
                Some(merger)
            }
            _ => None,
        };
        let merged = merger.as_ref().map(|merger| merger.finished());
        // A table that already holds commits to merge: begin with them.
        if let (Some(merger), Some(table)) = (merger.as_mut(), table.as_mut()) {
            merger.plan(table).await;
        }
        let mut pending: Vec<StoredFile> = Vec::new();
        // The log segments of commits made whose requests could not be
        // remembered beside the log, and what those are remembered by: kept
        // and let go of by the first commit that can.
        let mut unkept: (Vec<std::path::PathBuf>, Vec<crate::seen::Key>) = Default::default();
        let mut closed = false;
        // The look over the store that is under way, and when it began.
        let mut upkeep: Option<JoinHandle<()>> = None;
        let mut upkept = Instant::now();
        // The name this server asks to keep the table under.
        let keeper = cfg.writer.clone().unwrap_or_else(|| format!("unnamed-{}", uuid::Uuid::now_v7().simple()));
        // The wait between commits, see [`next_pace`], and the attempts
        // lost when it was last set.
        let mut pace = cfg.interval;
        let mut lost = metrics.commit_conflicts.load(Relaxed);
        // When rows were last committed, and whether what waited since has
        // been merged: see [`MergeConfig::quiet`].
        let quiet = cfg.merge.as_ref().and_then(|merge| merge.quiet);
        let (mut rows_at, mut settled) = (Instant::now(), false);
        let elsewhere = cfg.compactor;
        // Set where the server is to stop and the catalog names an older version than it has.
        let mut held_back: Option<(anyhow::Error, u64)> = None;
        'commits: while !closed {
            let lost_now = metrics.commit_conflicts.load(Relaxed);
            pace = next_pace(pace, cfg.interval, lost_now - lost);
            lost = lost_now;
            metrics.commit_pace_ms.store(pace.as_millis() as u64, Relaxed);
            metrics.commit_pace_max_ms.fetch_max(pace.as_millis() as u64, Relaxed);
            // On a table that is giving out versions as fast as it can, a
            // merge that has ended waits for the next commit of rows and is
            // put in the table then, not in between.
            let paced = pace > cfg.interval;
            let deadline = tokio::time::sleep(pace);
            tokio::pin!(deadline);
            loop {
                tokio::select! {
                    _ = &mut deadline => break,
                    file = files.recv_async() => match file {
                        Ok(file) => pending.push(file),
                        Err(_) => { closed = true; break; }
                    },
                    // A merge has ended: its files take their sources'
                    // place now, and whatever that makes due begins.
                    finished = async {
                        match &merged {
                            Some(merged) if !paced => merged.recv_async().await.ok(),
                            _ => std::future::pending().await,
                        }
                    } => {
                        if let (Some(finished), Some(merger), Some(table)) = (finished, merger.as_mut(), table.as_mut()) {
                            merger.settle(table, Some(finished)).await;
                            merger.plan(table).await;
                        }
                    },
                }
            }
            if let (Some(cfg), Some(table), Some(store)) = (cfg.upkeep.as_ref(), table.as_mut(), store.as_ref()) {
                // A commit takes old snapshots out of the metadata on its
                // way. With nothing to commit they go in a commit of their
                // own, so a table at rest is tidied too.
                if pending.is_empty() && !closed {
                    match table.expire(unix_ms() as i64 - cfg.keep.as_millis() as i64).await {
                        Ok(Some(outcome)) => {
                            metrics.expire_commits.fetch_add(1, Relaxed);
                            metrics.commit_conflicts.fetch_add(u64::from(outcome.conflicts), Relaxed);
                            metrics.metadata_bytes.fetch_add(outcome.metadata_bytes, Relaxed);
                            metrics.file_list_ns.fetch_add(outcome.file_list_ns, Relaxed);
                            metrics.file_list_bytes.fetch_add(outcome.file_list_bytes, Relaxed);
                        }
                        Ok(None) => {}
                        Err(err) => table.say_left("old snapshots stay in the metadata for now", &err),
                    }
                }
                // The store is looked over beside the commits, one look at
                // a time: it reads the versions from the store and changes
                // nothing of the table.
                if !elsewhere && upkept.elapsed() >= cfg.interval && upkeep.as_ref().map_or(true, |look| look.is_finished()) {
                    upkept = Instant::now();
                    // One of the table's writers at a time: the others
                    // would find the same versions to retire and the same
                    // objects to delete. Held for three looks, so a look
                    // that is late does not lose it, and a server that has
                    // gone is replaced within that time.
                    let asked = match table.is_set_back().await {
                        Ok(()) => table.keep_as(&keeper, (cfg.interval * 3).max(Duration::from_secs(30))).await,
                        // Nothing is deleted by a version older than this server's.
                        Err(err) => Err(err),
                    };
                    match asked {
                        Ok(true) => {
                            // The keeper also merges what writers that have
                            // left the table had waiting: planned below,
                            // with the table read anew by the asking.
                            if let Some(merger) = merger.as_mut() {
                                merger.keeps(true);
                            }
                            // The keeper also lets go of the commits past
                            // the table's retention, but for those a merge
                            // of its own is reading: they go at a later look.
                            // The table's own word on how long first, then
                            // what this server is told.
                            if let Some(retention) = table.retention().or(cfg.retention) {
                                let reading = merger.as_ref().map(|merger| merger.reading()).unwrap_or_default();
                                match crate::upkeep::drop_old(table, retention, &reading, false).await {
                                    Ok(dropped) if dropped.commits > 0 => {
                                        metrics.retention_commits.fetch_add(1, Relaxed);
                                        metrics.retention_files.fetch_add(dropped.files, Relaxed);
                                        metrics.retention_rows.fetch_add(dropped.rows, Relaxed);
                                        metrics.retention_bytes.fetch_add(dropped.bytes, Relaxed);
                                    }
                                    Ok(_) => {}
                                    Err(err) => table.say_left("rows past the table's retention stay for now", &err),
                                }
                            }
                            // And lists the commits no merge takes again
                            // in fewer manifests.
                            for _ in 0..crate::upkeep::GATHER_ROUNDS {
                                let gathered = match crate::upkeep::commits_of(table).await {
                                    Ok(commits) => match merger.as_ref().map(|merger| merger.settled(&commits)) {
                                        Some(settled) => crate::upkeep::gather(table, &commits, settled).await,
                                        None => Ok(Default::default()),
                                    },
                                    Err(err) => Err(err),
                                };
                                match gathered {
                                    Ok(gathered) if gathered.manifests > 0 => {
                                        metrics.gather_commits.fetch_add(1, Relaxed);
                                        metrics.gather_manifests.fetch_add(gathered.manifests, Relaxed);
                                        metrics.gather_files.fetch_add(gathered.files, Relaxed);
                                    }
                                    Ok(_) => break,
                                    Err(err) => {
                                        table.say_left("the table's settled commits stay in manifests of their own for now", &err);
                                        break;
                                    }
                                }
                            }
                            // And the lists of its files an earlier release
                            // left without a sum have one from here on.
                            if let Err(err) = table.seal().await {
                                table.say_left("the table's lists of files stay as they are for now", &err);
                            }
                            let (store, cfg, metrics, shape) = (store.clone(), cfg.clone(), metrics.clone(), table.options().shape);
                            upkeep = Some(tokio::spawn(async move { crate::upkeep::run_counted(&store, shape, &cfg, &metrics).await }));
                        }
                        Ok(false) => {
                            if let Some(merger) = merger.as_mut() {
                                merger.keeps(false);
                            }
                        }
                        Err(err) => table.say_left("could not ask who keeps the table, so no look over the store this time", &err),
                    }
                    // A keeper with no rows of its own coming plans at no
                    // other time.
                    if let Some(merger) = merger.as_mut().filter(|merger| merger.keeping()) {
                        merger.plan(table).await;
                    }
                }
            }
            // A batch whose other files are still on their way waits for them.
            let mut batch = whole_batches(&mut pending, |file| (Arc::as_ptr(&file.tokens) as usize, file.tokens.files()));
            if batch.is_empty() {
                // No rows this time: the merges that waited for this commit.
                if let (true, Some(merger), Some(table)) = (paced, merger.as_mut(), table.as_mut()) {
                    merger.settle(table, None).await;
                    merger.plan(table).await;
                }
                // The table has gone quiet: what the policy would have wait
                // for more is merged now. Looked at again once those merges
                // have ended, and then not until rows have come again.
                if let (Some(quiet), Some(merger), Some(table)) = (quiet, merger.as_mut(), table.as_mut()) {
                    // And once more after whatever a merge has put in the
                    // table since: a fold leaves each day files to put
                    // together.
                    if merger.changed() {
                        settled = false;
                    }
                    if !closed && !settled && pending.is_empty() && rows_at.elapsed() >= quiet && merger.idle() {
                        if let Some(under_way) = merger.plan_quiet(table).await {
                            settled = !under_way;
                        }
                    }
                }
                // Merges that were due and had no place or no memory, which
                // other tables' had, and merges that failed: nothing else
                // looks after them in a table that takes no rows, as one does
                // not whose senders are told to send again for as long as
                // too many wait for just those.
                if let (false, Some(merger), Some(table)) = (closed, merger.as_mut(), table.as_mut()) {
                    if merger.due_again() {
                        merger.plan(table).await;
                    }
                }
                if closed && !pending.is_empty() {
                    eprintln!("{} files of batches that never arrived whole are not committed: their rows stay in the write-ahead log", pending.len());
                }
                continue;
            }
            // Write-ahead: nothing goes to the table before the log holds
            // the last frame of every request whose rows these files are,
            // synced where the log syncs. Where the log's disk is well that
            // is long past. Where it stalls the commit waits with it, and
            // whatever a server killed meanwhile has in its table, it has
            // in its log too ([`crate::wal::Synced`]).
            let behind: Vec<crate::wal::Synced> = batch.iter().flat_map(|file| file.tokens.frames()).filter(|frame| !frame.is()).collect();
            if !behind.is_empty() {
                metrics.commits_waited_for_log.fetch_add(1, Relaxed);
                for frame in behind {
                    if let Err(err) = frame.wait().await {
                        // The log has failed, and the server ends with it:
                        // these rows stay out of the table.
                        eprintln!("commit not made: {err:#}");
                        end();
                    }
                }
            }
            let started = Instant::now();
            (rows_at, settled) = (started, false);
            // The write-ahead log segments behind these files.
            let logged: Vec<std::path::PathBuf> = match cfg.log {
                Some(_) => batch.iter().flat_map(|file| file.tokens.wal_paths()).collect(),
                None => Vec::new(),
            };
            let rows: u64 = batch.iter().map(|f| f.rows).sum();
            let count = batch.len() as u64;
            let mut known = true;
            if let (Some(table), Some(store)) = (table.as_mut(), store.as_ref()) {
                let files: Vec<DataFile> = batch
                    .iter()
                    .map(|f| DataFile {
                        path: store.url_for(&f.relative_path),
                        size: f.size,
                        rows: f.rows,
                        min_ts_ns: f.min_ts_ns,
                        max_ts_ns: f.max_ts_ns,
                        sorted: cfg.sorted,
                        day: f.day,
                        stats: cfg.column_stats.then(|| ColumnStats::from_footer(&f.metadata)),
                        index: f.index.as_ref().map(|(path, size)| IndexFile { path: store.url_for(path), size: *size, tail: f.index_tail }),
                        index_blob: f.index_blob.as_ref().and_then(|bytes| {
                            let first_group = f.metadata.row_groups().first()?;
                            Some((bytes.clone(), first_group.num_rows() as u64))
                        }),
                    })
                    .collect();
                // The aggregates of exactly this commit's files. One file
                // without a summary and there is nothing exact to publish.
                let delta = cfg.aggregates.then(|| {
                    let t = Instant::now();
                    let mut delta = TableAggregates::default();
                    for file in &batch {
                        delta.merge(&TableAggregates::from_file(file.summary.as_ref()?));
                    }
                    metrics.aggregate_ns.fetch_add(t.elapsed().as_nanos() as u64, Relaxed);
                    Some(delta)
                });
                let delta = delta.flatten();
                if cfg.aggregates && delta.is_none() {
                    eprintln!("a file arrived without a summary: this commit ends the table's aggregates");
                }
                // The log segments behind these files, named in the commit:
                // and with them those of earlier commits whose files their
                // writers have still to let go of, which a start must not
                // read either ([`crate::wal::committed_and_held`]).
                let record = cfg
                    .log
                    .as_ref()
                    .filter(|_| !logged.is_empty())
                    .map(|log| (log.name.as_str(), crate::wal::record(unix_ms(), logged.iter().cloned().chain(crate::wal::committed_and_held(&logged)))));
                match table.append_logged(&files, delta.as_ref(), record.as_ref().map(|(log, record)| (*log, record.as_str()))).await {
                    Ok(outcome) => {
                        metrics.commit_conflicts.fetch_add(u64::from(outcome.conflicts), Relaxed);
                        metrics.aggregate_ns.fetch_add(outcome.aggregate_ns, Relaxed);
                        metrics.aggregate_bytes.fetch_add(outcome.aggregate_bytes, Relaxed);
                        metrics.index_files_committed.fetch_add(files.iter().filter(|f| f.index.is_some() || f.index_blob.is_some()).count() as u64, Relaxed);
                        metrics.statistics_ns.fetch_add(outcome.statistics_ns, Relaxed);
                        metrics.statistics_bytes.fetch_add(outcome.statistics_bytes, Relaxed);
                        metrics.metadata_bytes.fetch_add(outcome.metadata_bytes, Relaxed);
                        metrics.file_list_ns.fetch_add(outcome.file_list_ns, Relaxed);
                        metrics.file_list_bytes.fetch_add(outcome.file_list_bytes, Relaxed);
                    }
                    // No log bears these rows, and whether they are in the
                    // table cannot be told. They are let go of as committed
                    // rows are, and counted apart ([`Metrics::rows_in_doubt`]).
                    // Rows a log bears are never let go of so, whatever is
                    // said of their commit: the log is what still has them.
                    Err(err) if record.is_none() && err.is::<NotKnown>() => {
                        eprintln!("rows may be lost: {err:#}. The server goes on");
                        known = false;
                    }
                    // Told to stop while the catalog names an older version
                    // than this server has: nothing is committed there, and
                    // the log keeps the rows.
                    Err(err) if record.is_some() && err.is::<SetBack>() => {
                        held_back = Some((err, rows));
                        break 'commits;
                    }
                    Err(err) => {
                        // The table cannot be advanced, or bears what is not
                        // this server's. Stop loudly: the files are in the
                        // store and the WAL still holds their rows, so a
                        // restart loses nothing.
                        eprintln!("commit failed: {err:#}");
                        #[cfg(test)]
                        tests::STOPPING.lock().unwrap().push(store.url.clone());
                        // What is taken while this waits is read back from
                        // the log. Without one it is lost with the rest, and
                        // no start stops at a version that is made late.
                        if cfg.log.is_some() {
                            cfg.sends.stop().await;
                        }
                        #[cfg(test)]
                        tests::stopped(&store.url, &err).await;
                        end();
                    }
                }
            }
            let commit_ns = started.elapsed().as_nanos() as u64;
            if abort_after_commits() == Some(metrics.commits.load(Relaxed) + 1) {
                eprintln!("SIGLAKE_TEST_ABORT_AFTER_COMMITS: stopping with this commit made and its write-ahead log held");
                std::process::abort();
            }
            // The files wait no longer: what is kept of them in memory is
            // the merger's to hold or let go from here.
            for file in batch.iter_mut() {
                file.waits = None;
            }
            // Merging behind ingest: these files' bytes stay at hand for
            // it, and what this commit made due begins. Before the rows are
            // counted as committed, so that whoever sees them committed
            // also sees their merge under way.
            if let (Some(merger), Some(table)) = (merger.as_mut(), table.as_mut()) {
                if known {
                    merger.keep(&mut batch);
                }
                merger.settle(table, None).await;
                merger.plan(table).await;
            }
            // Only now are the rows in the table: let go of their WAL files,
            // for good before the next commit says nothing of them. What
            // their requests are remembered by goes with the files, and is
            // kept beside the log first: a server that starts after this
            // knows them still ([`crate::seen`]).
            let mut keys: Vec<crate::seen::Key> = batch.iter().flat_map(|file| file.tokens.take_keys()).collect();
            let mut let_go: Vec<std::path::PathBuf> = batch.iter().flat_map(|file| file.tokens.committed()).collect();
            drop(batch);
            // With those of the commits before whose keys could not be
            // kept. Where they cannot be, the files are not let go of:
            // their frames are then the one place a server that starts
            // would know those requests from, and it keeps them itself
            // before it deletes a file ([`crate::wal::left`]). They stay in
            // the log, named by every commit after as by their own
            // ([`crate::wal::stays_named`]), until a commit has kept them.
            keys.append(&mut unkept.1);
            let_go.append(&mut unkept.0);
            match crate::seen::keep(if let_go.is_empty() { &logged } else { &let_go }, &keys) {
                Ok(()) => crate::wal::let_go(&let_go),
                Err(err) => {
                    eprintln!("the keys of {} committed requests were not kept beside the log, and the {} segments that hold them stay in it until they are: {err:#}", keys.len(), let_go.len());
                    crate::wal::stays_named(&let_go);
                    unkept = (let_go, keys);
                }
            }
            metrics.commit_ns.fetch_add(commit_ns, Relaxed);
            if known {
                metrics.commits.fetch_add(1, Relaxed);
                metrics.rows_committed.fetch_add(rows, Relaxed);
                metrics.files_committed.fetch_add(count, Relaxed);
            }
        }
        if let Some((_, rows)) = &mut held_back {
            // What the workers still have goes the same way.
            while let Ok(file) = files.recv_async().await {
                pending.push(file);
            }
            *rows += pending.iter().map(|file| file.rows).sum::<u64>();
        }
        // The last commit is made. Merges under way are finished and put
        // in the table: what they have stored is not left unnamed. One
        // that still waits for its place has stored nothing, and is left.
        // Work on old files is ended where it is, and what it was sending
        // given up in the store.
        let mut waited = false;
        if let (Some(merger), Some(table)) = (merger.as_mut(), table.as_mut()) {
            merger.leave();
            merger.drain(table).await;
            merger.close(table).await;
            waited = true;
        }
        // A look over the store that is under way ends before the server does.
        if let Some(look) = upkeep {
            let _ = look.await;
        }
        // Another writer's file list may have been stored after this one's
        // newer one, both under the one fixed name. Left so, every first
        // read of the table would go the longer way: see that the name
        // holds the newest version's before going.
        if let Some(table) = table.as_mut() {
            let published = async {
                table.refresh().await?;
                table.republish().await
            };
            match published.await {
                Ok(true) => eprintln!("the file list under its fixed name was not the newest version's: written again"),
                Ok(false) => {}
                Err(err) => table.say_left("the file list under its fixed name was not checked", &err),
            }
        }
        match held_back {
            Some((err, rows)) => Err(err.context(format!("{rows} rows are not in the table and stay in the write-ahead log, from which the next start reads them"))),
            None => Ok(waited),
        }
    });
    Ok(CommitterHandle { task, logged, stops, set_back })
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// The servers that stopped with a commit that failed, each by where its
    /// table is and with what it said.
    pub(crate) static STOPPED: std::sync::Mutex<Vec<(String, String)>> = std::sync::Mutex::new(Vec::new());

    /// Those that are about to, by where the table is that they stop at.
    pub(crate) static STOPPING: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());

    /// In the place of the end of the process, which is every test's: from
    /// here on this committer does nothing more.
    pub(super) async fn stopped(url: &str, err: &anyhow::Error) {
        STOPPED.lock().unwrap().push((url.to_string(), format!("{err:#}")));
        std::future::pending().await
    }

    /// The end of a server whose commit failed is an exit with status 1, and
    /// no signal: of a process of its own, which is this test run again with
    /// a word to say so. What it was to do as it exits is not done.
    #[test]
    fn a_server_whose_commit_failed_exits_with_a_status_and_by_no_signal() {
        use std::os::unix::process::ExitStatusExt;
        extern "C" fn at_exit() {
            println!("what is done at an exit is done");
        }
        const ENDS: &str = "SIGLAKE_TEST_ENDS";
        if std::env::var_os(ENDS).is_some() {
            // SAFETY: the function lives as long as the program.
            unsafe { libc::atexit(at_exit) };
            // Another thread is in the middle of something, for good.
            std::thread::spawn(|| std::thread::sleep(Duration::from_secs(3600)));
            end();
        }
        let this = std::env::current_exe().unwrap();
        let ended = std::process::Command::new(this).args(["--exact", "commit::tests::a_server_whose_commit_failed_exits_with_a_status_and_by_no_signal", "--nocapture"]).env(ENDS, "1").output().unwrap();
        let said = String::from_utf8_lossy(&ended.stdout);
        assert_eq!((ended.status.code(), ended.status.signal(), ended.status.core_dumped()), (Some(1), None, false), "{said}");
        assert!(said.contains("running 1 test") && !said.contains("at an exit"), "{said}");
    }

    /// A server that stops waits for what is on its way until the last of it
    /// is back, and no longer than it says, by a clock that moves only while
    /// all wait. What comes to be sent after the stop is decided never is.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_stop_waits_for_what_is_out_and_no_longer_than_it_says() {
        // How long each of those out takes, and what the stop then finds.
        let second = Duration::from_secs(1);
        for (takes, waits, left) in [(vec![], Duration::ZERO, 0), (vec![second], second, 0), (vec![second, second * 2], second * 2, 0), (vec![second, second * 3600], STOP_WAITS, 1)] {
            let sends = Arc::new(Sends::default());
            for takes in &takes {
                let (sends, takes, (told, out)) = (sends.clone(), *takes, tokio::sync::oneshot::channel());
                tokio::spawn(async move {
                    let _out = sends.one().await;
                    told.send(()).unwrap();
                    tokio::time::sleep(takes).await;
                });
                out.await.unwrap();
            }
            let from = tokio::time::Instant::now();
            let late = async {
                tokio::time::sleep(second / 2).await;
                tokio::time::timeout(second * 7200, sends.one()).await.is_err()
            };
            let (stopped, never_sent) = tokio::join!(async { (sends.stop().await, from.elapsed()) }, late);
            assert_eq!((stopped, never_sent), (((takes.len(), left), waits), true), "{takes:?}");
        }
    }

    /// So it is with a table kept by its own directory: what makes its
    /// version is not sent once the server stops.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_table_kept_by_its_own_directory_sends_nothing_for_a_server_that_stops() {
        use crate::iceberg::tests::{delta, there};
        let store = Store { store: Arc::new(object_store::memory::InMemory::new()), prefix: String::new(), url: "memory:///sends-nothing".to_string(), pointer: None, again: None };
        let sends = Arc::new(Sends::default());
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        table.sends_by(sends.clone());
        table.append(&[there(&store, "f1", 1).await], Some(&delta(1, "api"))).await.unwrap();
        let before = table.version();
        assert_eq!(sends.stop().await, (0, 0));
        let (late, counted) = ([there(&store, "f2", 2).await], delta(2, "api"));
        assert!(tokio::time::timeout(Duration::from_secs(3600), table.append(&late, Some(&counted))).await.is_err());
        let now = Table::open(store, TableOptions::default()).await.unwrap().unwrap();
        assert_eq!((now.version(), now.total_rows()), (before, 10));
    }

    #[test]
    fn a_batch_is_committed_when_all_its_files_have_arrived() {
        // (batch, the files it was written as, which of them this is)
        let mut pending = vec![(1, 1, 0), (2, 2, 0), (3, 2, 0), (3, 2, 1), (4, 3, 0), (4, 3, 2)];
        let taken = whole_batches(&mut pending, |file| (file.0, file.1));
        assert_eq!(taken, vec![(1, 1, 0), (3, 2, 0), (3, 2, 1)]);
        assert_eq!(pending, vec![(2, 2, 0), (4, 3, 0), (4, 3, 2)]);
        // The rest arrive: all of it goes.
        pending.extend([(2, 2, 1), (4, 3, 1)]);
        assert_eq!(whole_batches(&mut pending, |file| (file.0, file.1)).len(), 5);
        assert!(pending.is_empty() && whole_batches(&mut pending, |file: &(usize, usize, usize)| (file.0, file.1)).is_empty());
    }

    /// A batch whose worker ended a file early is written as more files
    /// than it began with, and counts each before it hands over the file
    /// that was ended ([`crate::pipeline::BatchTokens::another`]): the
    /// first of them, arrived alone, is not the whole batch.
    #[test]
    fn a_batch_that_grew_waits_for_the_files_it_grew_by() {
        use crate::pipeline::BatchTokens;
        let asked = |file: &Arc<BatchTokens>| (Arc::as_ptr(file) as usize, file.files());
        let (grew, other) = (BatchTokens::new(Vec::new(), 1, None), BatchTokens::new(Vec::new(), 1, None));
        // One file as the batch began; another counted, and only then is
        // the first handed over.
        grew.another();
        let mut pending = vec![grew.clone(), other.clone()];
        let taken = whole_batches(&mut pending, asked);
        assert!(taken.len() == 1 && Arc::ptr_eq(&taken[0], &other), "the batch of one file goes, and no file of the one that grew");
        assert!(pending.len() == 1 && Arc::ptr_eq(&pending[0], &grew));
        // It grows again before its second file arrives: both wait.
        grew.another();
        pending.push(grew.clone());
        assert!(whole_batches(&mut pending, asked).is_empty() && pending.len() == 2);
        // The third and last: all of it goes at once.
        pending.push(grew.clone());
        assert_eq!(whole_batches(&mut pending, asked).len(), 3);
        assert!(pending.is_empty() && grew.files() == 3);
    }

    #[test]
    fn a_writer_spaces_its_commits_out_while_they_lose_and_no_further() {
        let interval = Duration::from_secs(5);
        // Alone, or losing nothing: the interval, however long it goes on.
        let mut pace = interval;
        for _ in 0..100 {
            pace = next_pace(pace, interval, 0);
        }
        assert_eq!(pace, interval);
        // Losing every time: longer and longer, up to the slowest pace.
        for _ in 0..100 {
            pace = next_pace(pace, interval, 3);
        }
        assert_eq!(pace, interval * SLOWEST_PACE);
        // An attempt or two lost each time: no longer, and no shorter.
        for (from, lost) in [(interval, 1), (interval, LOSSES_BORNE), (interval * 4, 1)] {
            let mut pace = from;
            for _ in 0..100 {
                pace = next_pace(pace, interval, lost);
            }
            assert_eq!(pace, from);
        }
        // One commit in five losing many holds the pace about where it is.
        let mut pace = interval * 4;
        for round in 0..50 {
            pace = next_pace(pace, interval, if round % 5 == 0 { LOSSES_BORNE + 1 } else { 0 });
        }
        assert!(pace > interval * 3 && pace < interval * 5, "{pace:?}");
        // And it comes back when the others have gone.
        for _ in 0..100 {
            pace = next_pace(pace, interval, 0);
        }
        assert_eq!(pace, interval);
    }

    /// A committer's settings for a table of logs without indexes, which
    /// nobody merges or looks over.
    fn of_no_index() -> CommitConfig {
        CommitConfig {
            interval: Duration::from_secs(1),
            catalog: true,
            sorted: true,
            shape: Shape::Otel,
            partition: Partition::None,
            column_stats: false,
            aggregates: false,
            positions: false,
            fields: false,
            minutes: false,
            attributes: Default::default(),
            index: None,
            over_old: false,
            from_older: false,
            merge: None,
            upkeep: None,
            compactor: false,
            writer: None,
            log: None,
            sends: Default::default(),
            one_of_several: false,
            merge_places: None,
            behind: None,
        }
    }

    /// A server whose `--index` is not what its table was made with does not
    /// start, and says which of the two has what: whoever reads the table
    /// takes its word for what every index of it holds. So it is at any
    /// start, and not only at one that is to leave later versions out.
    #[test]
    fn a_server_whose_indexes_are_not_its_tables_does_not_start() {
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let store = Store { store: Arc::new(object_store::memory::InMemory::new()), prefix: String::new(), url: "memory:///of-other-indexes".to_string(), pointer: None, again: None };
        let words = |any_script| Some(crate::index::IndexSet { seg3: true, any_script, ..Default::default() });
        let made = || CommitConfig { index: words(false), ..of_no_index() };
        let start = |cfg| spawn_committer(runtime.handle(), cfg, Some(store.clone()), flume::unbounded().1, Arc::new(Metrics::default()));
        // The first start makes the table, and ends as its input does.
        runtime.block_on(start(made()).unwrap().join()).unwrap();
        let fields = crate::index::indexed_fields(Shape::Otel, true, false, Default::default()).join(", ");
        for (other, why) in [
            (CommitConfig { positions: true, ..made() }, "was created without positions in its indexes, and --index asks for files with them".to_string()),
            (CommitConfig { fields: true, ..made() }, format!("was created with the values of [] in its indexes, and --index asks for files with [{fields}]")),
            (
                CommitConfig { index: words(true), ..made() },
                "was made with words of ASCII letters and digits in its indexes, and this server would write them of letters and digits of any script: it is written as it was made by a server of several tables (--tables-root)".to_string(),
            ),
        ] {
            let said = start(other).err().map(|err| format!("{err:#}"));
            assert_eq!(said, Some(format!("the table at {} {why}", store.url)), "a server with other indexes than its table's");
        }
        runtime.block_on(start(made()).unwrap().join()).unwrap();
    }

    /// A server without a write-ahead log goes on where the answer to a
    /// commit of rows is lost and the table no longer says whether it was
    /// made: here another writer has merged them into another file, and
    /// upkeep has retired their version. The rows are not put in again, are
    /// counted apart from those committed, and what comes after them goes
    /// into the table. Nor are their file's bytes kept for a merge that
    /// nobody plans.
    #[test]
    fn a_server_without_a_log_goes_on_after_rows_of_which_it_is_not_known_whether_they_are_in_the_table() {
        use crate::catalog::{Catalog, Fate, TableName};
        use object_store::ObjectStoreExt;
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().start_paused(true).build().unwrap();
        let catalog = Catalog::memory();
        let store = Store { store: Arc::new(object_store::memory::InMemory::new()), prefix: String::new(), url: "memory:///goes-on".to_string(), pointer: None, again: None };
        let place = || store.clone().in_catalog(catalog.clone(), TableName { namespace: "tests".to_string(), table: "goes-on".to_string() });
        let cfg = CommitConfig {
            merge: Some(MergeConfig { policy: Default::default(), jobs: 1, old_jobs: 1, fetches: 1, keep_bytes: 1 << 20, left_after: None, quiet: None, runtime: runtime.handle().clone(), fold: None }),
            ..of_no_index()
        };
        let metrics = Arc::new(Metrics::default());
        let (send, input) = flume::unbounded();
        let committer = spawn_committer(runtime.handle(), cfg, Some(place()), input, metrics.clone()).unwrap();
        let rows = crate::room::tests::said_by_resources(Shape::Otel, b"a", 10, 10);
        let made = crate::parquet_out::encode(&rows, &crate::parquet_out::writer_properties(&Default::default(), Shape::Otel).unwrap(), 0, Vec::new()).unwrap();
        let stored = |name: &str, rows: u64| StoredFile { relative_path: format!("data/{name}.parquet"), size: 4, index: None, index_tail: 0, index_blob: None, summary: None, metadata: made.metadata.clone(), rows, min_ts_ns: 0, max_ts_ns: 0, day: None, tokens: crate::pipeline::BatchTokens::new(Vec::new(), 1, None), kept: Some((vec![0u8; 4].into(), None)), waits: None };
        let file = |name: &str, rows: u64| DataFile { path: store.url_for(&format!("data/{name}.parquet")), size: 4, rows, min_ts_ns: 0, max_ts_ns: 0, sorted: true, day: None, stats: None, index: None, index_blob: None };
        let committed = |rows: u64| {
            let metrics = metrics.clone();
            async move {
                tokio::time::timeout(Duration::from_secs(60), async {
                    while metrics.rows_committed.load(Relaxed) < rows {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                })
                .await
                .expect("the server goes on");
            }
        };
        let held = runtime.block_on(async {
            for name in ["before", "in-doubt", "merged", "others-1", "others-2"] {
                store.store.put(&store.key(&format!("data/{name}.parquet")), vec![0u8; 4].into()).await.unwrap();
            }
            send.send(stored("before", 10)).unwrap();
            committed(10).await;
            let answer = catalog.lose_an_answer(Fate::Done);
            send.send(stored("in-doubt", 20)).unwrap();
            answer.done().await;
            let mut other = Table::open(place(), TableOptions::default()).await.unwrap().unwrap();
            other.keep_snapshots_for(Some(Duration::ZERO));
            let groups = other.list_files().await.unwrap();
            let all: Vec<_> = other.manifests().to_vec().into_iter().zip(groups).map(|(manifest, files)| (manifest, files.as_ref().clone())).collect();
            other.replace(&all, &[file("merged", 30)]).await.unwrap();
            for name in ["others-1", "others-2"] {
                other.append(&[file(name, 1)], None).await.unwrap();
            }
            // By the clock of the machine: the runtime's stands still.
            std::thread::sleep(Duration::from_millis(20));
            other.expire(unix_ms() as i64).await.unwrap();
            std::thread::sleep(Duration::from_millis(20));
            let keep = crate::upkeep::UpkeepConfig { keep: Duration::ZERO, interval: Duration::ZERO, orphans_after: None, retention: None, anothers: false };
            let mut report = crate::upkeep::Report::default();
            crate::upkeep::run(&place(), Shape::Otel, &keep, false, &mut report).await.unwrap();
            assert_eq!(report.versions_retired, other.version() - 1);
            answer.over();
            send.send(stored("after", 40)).unwrap();
            committed(50).await;
            assert_eq!(metrics.merge_held_bytes.load(Relaxed), 8);
            drop(send);
            committer.join().await.unwrap();
            crate::iceberg::read_snapshot_from_manifests(&place(), Shape::Otel).await.unwrap().unwrap()
        });
        let mut names: Vec<&str> = held.files.iter().map(|file| file.path.rsplit('/').next().unwrap()).collect();
        names.sort();
        assert_eq!((names, held.rows), (vec!["after.parquet", "merged.parquet", "others-1.parquet", "others-2.parquet"], 72));
        // The 20 rows are not among those the server says it has committed.
        assert_eq!((metrics.commits.load(Relaxed), metrics.rows_committed.load(Relaxed), metrics.files_committed.load(Relaxed)), (2, 50, 2));
        let said = metrics.snapshot();
        assert!(said.commits_in_doubt >= 1 && said.rows_in_doubt >= 20, "{} commits, {} rows", said.commits_in_doubt, said.rows_in_doubt);
    }
}
