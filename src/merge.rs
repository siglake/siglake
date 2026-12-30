//! Merging small data files into large ones.
//!
//! Ingest writes a file per worker every few seconds, so that rows are
//! searchable soon. A question then has thousands of files to open. This
//! puts the files of whole commits together into files of about
//! `--target-rows` rows and replaces them in the table in one snapshot.
//!
//! It is done the way a search engine merges segments, without reading a row:
//!
//! * The Parquet file is spliced. Each row group of each source file becomes
//!   a row group of the merged file, its column chunks copied byte for byte
//!   with their page indexes. Rows keep their order within a row group, which
//!   is time order, and the row groups follow one another by earliest time.
//!   The merged file as a whole is not sorted, and does not say it is.
//!   Small row groups that follow one another are the exception: they are
//!   read and written again as one, in the same order ([`Together`]).
//! * The index is merged. The terms of the source indexes are walked in
//!   order together, and a term's rows in each source, moved up by the rows
//!   before that source, follow one another as its rows in the merged file.
//!   No text is tokenized again.
//! * The rows per minute and per counted value are added up.
//!
//! The files replaced stay in the store: earlier snapshots still name them.

use std::collections::{BTreeMap, HashSet, VecDeque};
use std::io::Write;
use std::ops::Range;
use std::sync::Arc;
use std::time::Instant;

use anyhow::{bail, ensure, Context, Result};
use bytes::{Buf, Bytes};
use futures_util::future::{BoxFuture, FutureExt};
use futures_util::stream::{self, StreamExt, TryStreamExt};
use object_store::path::Path as StorePath;
use object_store::ObjectStoreExt;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use parquet::arrow::arrow_writer::{compute_leaves, ArrowColumnWriter, ArrowRowGroupWriterFactory};
use parquet::column::writer::ColumnCloseResult;
use parquet::errors::ParquetError;
use parquet::file::metadata::{KeyValue, PageIndexPolicy, ParquetMetaData, ParquetMetaDataReader};
use parquet::file::properties::WriterProperties;
use parquet::file::reader::{ChunkReader, Length};
use parquet::file::writer::SerializedFileWriter;
use serde_json::json;
use tokio::sync::{mpsc, OwnedSemaphorePermit, Semaphore};

use crate::batch::{Lane, Partition, Shape};
use crate::iceberg::{ColumnStats, DataFile, IndexFile, LiveFile, ManifestRef, Table, TableOptions};
use crate::index::{self, ColumnCounts, Positions, Seg3Builder, GROUP_COUNTS_KEY, GROUP_COUNT_BYTES, GROUP_COUNT_CAP, SEG2_BLOB_TYPE, SEG3_BLOB_TYPE, SEG4_BLOB_TYPE, TIME_BUCKETS_KEY};
use crate::room::{self, BATCH_BYTES};
use crate::keys::{BuiltKeys, KeysOf, MergedKeys, Tape, KEYS_BLOB_TYPE, KEYS_TABLE_BLOB_TYPE};
use crate::seg2::{Directory, Entry, Group, Place, PositionsPlace, Terms, Trailer, TRAILER_LEN};
use crate::sink::{put_multipart, SinkSpec, Store, Upload};
use crate::work::{goes_on, waited, Work};

#[derive(clap::Args, Debug, Clone)]
pub struct MergeArgs {
    /// The table: file:///dir, s3://bucket/prefix or gs://bucket/prefix.
    #[arg(long)]
    pub table: SinkSpec,
    #[arg(long, default_value = "us-west-2")]
    pub region: String,
    #[arg(long, default_value = "otel")]
    pub shape: Shape,
    #[arg(long, default_value = "none")]
    pub partition: Partition,
    /// Rows a merged file aims for. Files of half as many or more are left
    /// as they are.
    #[arg(long, default_value_t = 10_000_000)]
    pub target_rows: u64,
    /// Commits of about one size are put together once there are this many...
    #[arg(long, default_value_t = 10)]
    pub merge_factor: usize,
    /// ...and at most this many at once.
    #[arg(long, default_value_t = 12)]
    pub max_merge_factor: usize,
    /// Commits of fewer rows than this are all of the smallest size.
    #[arg(long, default_value_t = 100_000)]
    pub min_level_rows: u64,
    /// Files whose newest row is at least `--old-after-secs` behind the
    /// table's newest are put together again into files of about this many
    /// rows. Zero for never.
    #[arg(long, default_value_t = 0)]
    pub old_target_rows: u64,
    #[arg(long, default_value_t = 86_400.0)]
    pub old_after_secs: f64,
    /// The most stored bytes the sources of one merged file come to, in
    /// GiB, their indexes not counted: a merge stops short of it, and a
    /// file of half as much or more is left as it is, whatever its rows.
    /// Zero for no bound. Rows of a few hundred bytes never meet it; very
    /// wide rows are left in more, smaller files than the targets in rows
    /// ask for.
    #[arg(long, alias = "merge-max-file-gib", default_value_t = 128.0)]
    pub max_file_gib: f64,
    /// Merge only what the policy says is due. Without this, the commits
    /// the policy would have wait for more are put together as well, so
    /// that nothing small is left.
    #[arg(long)]
    pub no_leftovers: bool,
    /// Commits' worth of files being merged at once.
    #[arg(long, default_value_t = 4)]
    pub jobs: usize,
    /// Source files being fetched at once, for each merge.
    #[arg(long, default_value_t = 16)]
    pub fetches: usize,
    /// Leave the per-column figures of merged files out of the manifests.
    #[arg(long)]
    pub no_column_stats: bool,
    /// Say what would be merged and stop.
    #[arg(long)]
    pub dry_run: bool,
    /// Threads for the work and the I/O.
    #[arg(long)]
    pub threads: Option<usize>,
}

impl MergeArgs {
    /// What the merges are planned by, as the flags say.
    fn policy(&self) -> Policy {
        Policy {
            target_rows: self.target_rows,
            merge_factor: self.merge_factor,
            max_merge_factor: self.max_merge_factor,
            min_level_rows: self.min_level_rows,
            old_target_rows: self.old_target_rows,
            old_after_ns: (self.old_after_secs * 1e9) as i64,
            // What rows are written again by is their server's or a
            // compactor's to know: this puts files together and no more.
            fold_late: false,
            max_file_bytes: Policy::bytes_of_gib(self.max_file_gib),
        }
    }
}

/// The files of some commits, and how they are to be put together.
pub(crate) struct Task {
    pub(crate) manifests: Vec<(ManifestRef, Vec<LiveFile>)>,
    pub(crate) outputs: Vec<Vec<LiveFile>>,
    /// Whether it puts merged files of days long past together again
    /// ([`Policy::old_target_rows`]), or is other work of whoever does
    /// that: a fold, or a merge of the late rows of one day.
    pub(crate) old: bool,
    /// Whether its files' rows are written again, each day's to files of
    /// its own ([`crate::fold`]): the one output names every source.
    pub(crate) fold: bool,
    /// Whether the bound on a merged file's stored bytes shaped it
    /// ([`Policy::max_file_bytes`]): it stops short of the rows it would
    /// have taken, or makes a file that for its bytes no merge takes
    /// again though its rows are few enough.
    pub(crate) bound: bool,
}

/// One merged file, stored.
pub(crate) struct Merged {
    pub(crate) file: DataFile,
    pub(crate) sources: usize,
    /// Of those, the ones whose bytes were at hand and not fetched.
    pub(crate) from_memory: usize,
    pub(crate) index_bytes: u64,
    pub(crate) terms: u64,
    pub(crate) fetch_ns: u64,
    pub(crate) splice_ns: u64,
    /// The rows of small row groups written again as larger ones.
    pub(crate) again_rows: u64,
    pub(crate) index_ns: u64,
    /// Of that, what the merging of the index waited for its sources'
    /// indexes to come from the store, and what it took after the last term
    /// to send what had been put by.
    pub(crate) index_wait_ns: u64,
    pub(crate) index_pour_ns: u64,
    pub(crate) store_ns: u64,
}

/// A commit of the table: its manifest and the files that lists.
pub(crate) type Commit = (ManifestRef, Arc<Vec<LiveFile>>);

/// A file to merge, with its bytes and its index's when they are at hand.
#[derive(Clone)]
pub(crate) struct MergeSource {
    pub(crate) file: LiveFile,
    pub(crate) kept: Option<(Bytes, Option<Bytes>)>,
}

impl MergeSource {
    /// Whether the file's bytes are at hand, and its index's if it has one.
    fn at_hand(&self) -> bool {
        self.kept.as_ref().is_some_and(|(_, index)| index.is_some() == self.file.index.is_some())
    }
}

/// When commits' files are put together: Quickwit's stable log merge policy
/// with its defaults, a commit standing where Quickwit has a split.
///
/// The commits still to be merged are taken newest first and laid out in
/// levels: the first level holds commits under three times the newest's
/// rows (and under `min_level_rows`), and a commit that reaches a level's
/// bound begins the next, whose bound is three times that commit's rows.
/// Within a level, from its oldest commit, commits are gathered until there
/// are `max_merge_factor` of them or their rows reach `target_rows`. They
/// are merged when there are `merge_factor` or the rows reach the target,
/// and otherwise wait for more. A row is so written about once for every
/// level, however slowly rows arrive.
///
/// It departs from Quickwit's in one thing. A commit here can hold more rows
/// than the target, in many small files, and is then merged by itself into
/// files of about the target: ingest that fills a commit past the target
/// has its rows written twice, not three times.
///
/// And in a second: files of days long past are put together once more,
/// into larger ones ([`Policy::old_target_rows`]). A question that asks
/// every file for something pays for each file, and one about a recent day
/// reads more of a larger file; so the files that grow are those whose rows
/// are old, and a table of many days is asked through fewer files without
/// its newest day costing more.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Policy {
    /// Rows a merged file aims for. A commit with a file of half as many or
    /// more is left as it is.
    pub target_rows: u64,
    pub merge_factor: usize,
    pub max_merge_factor: usize,
    pub min_level_rows: u64,
    /// Rows a file of days long past aims for: files that are not small,
    /// are under half this many rows and are old enough are put together
    /// whenever they hold this many. Zero for never.
    pub old_target_rows: u64,
    /// How far behind the table's newest row a file's newest row is, in
    /// nanoseconds, for the file to count as old.
    pub old_after_ns: i64,
    /// Late rows are folded into their days: the files of late rows of
    /// several days ([`crate::batch::Lane::Mixed`]) are written again, a
    /// day's rows to files of their own ([`crate::fold`]), once they are
    /// not small, or have waited as long as makes a file old
    /// (`old_after_ns`) without becoming so.
    pub fold_late: bool,
    /// The most stored bytes the sources of one merged file come to, their
    /// indexes not counted; zero for no bound. The targets are in rows,
    /// and rows are of any length: spans that carry what a model was asked
    /// and said are 7 kB stored and more, and forty million of them one
    /// file of hundreds of GiB, which a question about an hour of it opens
    /// and a merge that fails near its end reads again whole. So a merge
    /// takes no more sources than come to this, and a file of half as
    /// much or more is as large as a file gets: no merge takes it again,
    /// whatever its rows ([`Policy::small`]). A file of fewer bytes is
    /// taken as before, so a merge at least doubles what it takes or
    /// makes a file that is taken no more, and nothing is copied for ever.
    pub max_file_bytes: u64,
}

impl Default for Policy {
    fn default() -> Self {
        Policy { target_rows: 10_000_000, merge_factor: 10, max_merge_factor: 12, min_level_rows: 100_000, old_target_rows: 0, old_after_ns: 86_400_000_000_000, fold_late: false, max_file_bytes: 0 }
    }
}

impl Policy {
    /// Whether a file is one a merge behind ingest still takes: of fewer
    /// than half the rows a merged file aims for and, where merged files
    /// are bounded in bytes, of fewer than half those; and none that its
    /// row groups keep out of every merge ([`Together::most`]).
    pub(crate) fn small(&self, file: &LiveFile) -> bool {
        !crate::batch::is_full(&file.path) && file.rows < self.target_rows / 2 && (self.max_file_bytes == 0 || file.size < self.max_file_bytes / 2)
    }

    /// Whether a commit of these files still waits for a merge behind
    /// ingest: each of them is small and, where merged files are bounded
    /// in bytes, they are within the bound together. A merge takes whole
    /// commits, so one whose files are past the bound together is in no
    /// merge: it is what it is for good, as a commit with a large file is,
    /// and is told so ([`settled`]). Left among those that wait it stood
    /// between the commits before it and after it at every plan.
    pub(crate) fn waits(&self, files: &[LiveFile]) -> bool {
        files.iter().all(|file| self.small(file)) && (self.max_file_bytes == 0 || files.iter().fold(0u64, |bytes, file| bytes.saturating_add(file.size)) <= self.max_file_bytes)
    }

    /// The bound in bytes that `gib` GiB are: none for zero or less, and a
    /// byte for anything more that comes to less than one, which is a
    /// bound that nothing is merged under and not the want of one.
    pub fn bytes_of_gib(gib: f64) -> u64 {
        if gib.is_finite() && gib > 0.0 {
            ((gib * (1u64 << 30) as f64) as u64).max(1)
        } else {
            0
        }
    }

    /// Which commits to put together now. `commits` are those still to be
    /// merged, newest first, each as its rows and its files. What comes back
    /// are ranges of them.
    fn due(&self, commits: &[(u64, usize)]) -> Vec<Range<usize>> {
        let mut chosen = Vec::new();
        let Some(&(newest, _)) = commits.first() else { return chosen };
        let mut levels: Vec<Range<usize>> = Vec::new();
        let (mut start, mut bound) = (0, newest.saturating_mul(3).max(self.min_level_rows));
        for (at, &(rows, _)) in commits.iter().enumerate() {
            if rows >= bound {
                levels.push(start..at);
                start = at;
                bound = rows.saturating_mul(3);
            }
        }
        levels.push(start..commits.len());
        for level in levels {
            let mut end = level.end;
            while end > level.start {
                let (mut begin, mut rows, mut files) = (end, 0u64, 0usize);
                while begin > level.start && end - begin < self.max_merge_factor.max(2) && rows < self.target_rows {
                    begin -= 1;
                    rows += commits[begin].0;
                    files += commits[begin].1;
                }
                if files < 2 || (rows < self.target_rows && end - begin < self.merge_factor.max(2)) {
                    break;
                }
                chosen.push(begin..end);
                end = begin;
            }
        }
        chosen
    }
}

/// The commits of `commits` that `writer` made, by what their manifests'
/// names say: all of them when no writer is given.
pub(crate) fn of_writer(commits: Vec<Commit>, writer: Option<&str>) -> Vec<Commit> {
    match writer {
        Some(writer) => commits.into_iter().filter(|(manifest, _)| crate::iceberg::manifest_writer(&manifest.path) == Some(writer)).collect(),
        None => commits,
    }
}

/// The writers other than `me` that have left the table: those whose
/// newest manifest among `commits` was written more than `after_ms` before
/// `now_ms`, by the manifests' names. A server at work commits every few
/// seconds and one at rest has merged what it had waiting. One that is gone
/// does neither, and what it left waiting stays as it is unless another
/// server takes it: see [`crate::merger::Merger::keeps`].
pub(crate) fn left_writers(commits: &[Commit], me: &str, now_ms: i64, after_ms: i64) -> Vec<String> {
    let mut newest: BTreeMap<&str, i64> = BTreeMap::new();
    for (manifest, _) in commits {
        let (Some(writer), Some(written)) = (crate::iceberg::manifest_writer(&manifest.path), crate::iceberg::manifest_time_ms(&manifest.path)) else { continue };
        let at = newest.entry(writer).or_insert(written);
        *at = (*at).max(written);
    }
    newest.into_iter().filter(|(writer, written)| *writer != me && now_ms - written > after_ms).map(|(writer, _)| writer.to_string()).collect()
}

/// What a plan does with the commits the policy would have wait for more
/// like them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Waiting {
    /// They wait: what a server does while rows arrive.
    Wait,
    /// They are put together, cut where their rows reach the target:
    /// nothing small is left. What `siglake merge` does of a table at rest.
    All,
    /// As `All`, by a server whose rows have stopped arriving and may start
    /// again: see [`to_settle`].
    Settle,
}

/// Whether a data file is one a merge made, by its name: `m-` and the 32
/// digits of an id, after `late-` for late rows and `late-thin-` for those
/// of thin days. A file a fold made is none: it is new to its day.
pub(crate) fn was_merged(path: &str) -> bool {
    let name = path.rsplit('/').next().unwrap_or(path);
    let name = name.strip_prefix("late-").unwrap_or(name);
    let name = name.strip_prefix("thin-").unwrap_or(name);
    let name = name.split('.').next().unwrap_or(name);
    let name = name.strip_suffix(crate::batch::FULL_SUFFIX).unwrap_or(name);
    name.strip_prefix("m-").is_some_and(|id| id.len() == 32 && id.bytes().all(|b| b.is_ascii_hexdigit()))
}

/// Of the commits a quiet table has waiting, those to put together now. A
/// file that an earlier merge made is among them only once the rest hold as
/// many rows as it does, the smallest such file first. So a file at least
/// doubles each time it is written again: a table whose rows come in
/// trickles, quiet after each, is left with a few files of unlike sizes and
/// has written each row a few times, where merging all that waits every
/// time would write the oldest rows once a trickle.
fn to_settle(waiting: Vec<Commit>) -> Vec<Commit> {
    let rows_of = |commit: &Commit| commit.1.iter().map(|f| f.rows).sum::<u64>();
    let made = |commit: &Commit| commit.1.iter().all(|f| was_merged(&f.path));
    let mut rows: u64 = waiting.iter().filter(|commit| !made(commit)).map(rows_of).sum();
    let mut earlier: Vec<(u64, usize)> = waiting.iter().enumerate().filter(|(_, commit)| made(commit)).map(|(at, commit)| (rows_of(commit), at)).collect();
    earlier.sort_unstable();
    let mut left = std::collections::HashSet::new();
    for (held, at) in earlier {
        if rows >= held {
            rows += held;
        } else {
            left.insert(at);
        }
    }
    waiting.into_iter().enumerate().filter(|(at, _)| !left.contains(at)).map(|(_, commit)| commit).collect()
}

/// The merges to make of `commits`, which are the table's in its order and
/// without those being merged already. What the policy would have wait is
/// dealt with as `waiting` says.
///
/// Commits of late rows ([`crate::batch::is_late`]) are planned apart from
/// the rest: a merged file holds late rows or none. Where late rows are
/// folded into their days ([`Policy::fold_late`]) the late rows of one day
/// are planned apart from those of any other, and from the files of late
/// rows of several days ([`crate::batch::Lane`]): a file of one day's late
/// rows, as a worker writes when a batch's late rows are all of a day and
/// a fold writes of every day, stays of that day whatever is merged into
/// it. Where they are not folded, the files of late rows are planned with
/// one another whatever days they hold ([`planned`]).
pub(crate) fn plan(commits: Vec<Commit>, policy: &Policy, waiting: Waiting) -> Vec<Task> {
    let newest = newest_ns(&commits);
    plan_at(commits, policy, waiting, newest)
}

/// The time of the newest row in the files of `commits`.
pub(crate) fn newest_ns(commits: &[Commit]) -> i64 {
    commits.iter().flat_map(|(_, files)| files.iter()).map(|f| f.max_ts_ns).max().unwrap_or(i64::MIN)
}

/// The late rows a day of the table whose commits these are: the rows of
/// its files of late rows, whatever their lanes, over the days from the
/// oldest of those rows to the newest. Nought in a table with none.
pub(crate) fn late_rows_a_day(commits: &[Commit]) -> u64 {
    let (mut rows, mut first, mut last) = (0u64, i64::MAX, i64::MIN);
    for file in commits.iter().flat_map(|(_, files)| files.iter()).filter(|file| crate::batch::is_late(&file.path)) {
        rows += file.rows;
        first = first.min(file.min_ts_ns.div_euclid(crate::batch::DAY_NS));
        last = last.max(file.max_ts_ns.div_euclid(crate::batch::DAY_NS));
    }
    match rows {
        0 => 0,
        _ => rows / (last - first + 1) as u64,
    }
}

/// [`plan`], with the time of the table's newest row given: by a server
/// that plans its own commits of a table other servers write too.
pub(crate) fn plan_at(commits: Vec<Commit>, policy: &Policy, waiting: Waiting, newest_ns: i64) -> Vec<Task> {
    plan_but(commits, policy, waiting, newest_ns, i64::MIN, &HashSet::new())
}

/// [`plan_at`], by a server with merges under way: `busy` names the commits
/// those are reading. None of them is planned again. To the merges of old
/// files a busy commit is a neighbour that is not taken: it ends the run
/// before it, as the file its merge is making will, so that a second merge
/// of old files begun beside the first takes what the next plan after the
/// first's end would have given it.
///
/// No merge takes a file of a gathered manifest
/// ([`crate::iceberg::is_gathered`]): those manifests are left out, and to
/// the merges of old files each of their files is a neighbour that is not
/// taken, as the commit that held it was before it was gathered.
///
/// `now_ms` is the time by this machine's clock, in milliseconds since
/// 1970, for what goes by how long ago a commit was written
/// ([`plan_mixed`]); `i64::MIN` where nothing is to go by that.
pub(crate) fn plan_but(commits: Vec<Commit>, policy: &Policy, waiting: Waiting, newest_ns: i64, now_ms: i64, busy: &HashSet<String>) -> Vec<Task> {
    let (walls, commits) = apart(commits, policy);
    let none = Vec::new();
    let mut tasks = Vec::new();
    for (lane, commits) in lanes_of(commits, policy) {
        match lane {
            Lane::Mixed if policy.fold_late => tasks.extend(plan_mixed(commits, policy, waiting, newest_ns, now_ms, busy)),
            _ => tasks.extend(plan_alike(commits, policy, waiting, newest_ns, busy, walls.get(&lane).unwrap_or(&none))),
        }
    }
    // In the order of the lanes: what is due of the rows that came on time,
    // then the folds. A fold is work on old files and takes the place one
    // merge of old files would. Where there is one such place, as beside an
    // ingest that fills the machine, the folds of a load of the hard corpus
    // need all of it, and put first they held it for the whole load while
    // the files of the other 96 rows in a hundred waited to be put
    // together: so the folds have what room those merges leave, but where a
    // server is behind and catches up ([`crate::merger::CatchUp`]).
    tasks
}

/// The lane of a commit: that of its files ([`crate::batch::lane`]) when
/// they are all of one, and otherwise the rows that came on time where
/// any of its files holds such, and the late rows of several days where
/// none does.
fn lane_of(files: &[LiveFile]) -> Lane {
    let mut lanes = files.iter().map(|f| crate::batch::lane(&f.path, f.min_ts_ns, f.max_ts_ns));
    let Some(first) = lanes.next() else { return Lane::Own };
    let (mut own, mut alike) = (first == Lane::Own, true);
    for lane in lanes {
        own |= lane == Lane::Own;
        alike &= lane == first;
    }
    match (own, alike) {
        (true, _) => Lane::Own,
        (false, true) => first,
        (false, false) => Lane::Mixed,
    }
}

/// The lane the commits of `lane` are planned in. Where late rows are
/// folded into their days that is their own. Where they are not, as in a
/// table with too few of them a day for a file each, the late rows of one
/// day are planned with those of several, as every file of late rows is
/// what it holds to a table that keeps none apart: left to itself, a batch
/// whose late rows were all of one day made that day a small file no merge
/// took, and a word asked of the whole table was looked up in each. A
/// billion rows of the hard corpus loaded so kept two, of 17,495 and
/// 250,326 rows, from its first two days. The file such a merge makes is
/// of the lane its rows' times give it.
fn planned(lane: Lane, policy: &Policy) -> Lane {
    match lane {
        Lane::Day(_) if !policy.fold_late => Lane::Mixed,
        lane => lane,
    }
}

/// `commits` by the lanes they are planned in ([`lane_of`], [`planned`]),
/// each lane's in the order they came in.
fn lanes_of(commits: Vec<Commit>, policy: &Policy) -> BTreeMap<Lane, Vec<Commit>> {
    let mut lanes: BTreeMap<Lane, Vec<Commit>> = BTreeMap::new();
    for commit in commits {
        lanes.entry(planned(lane_of(&commit.1), policy)).or_default().push(commit);
    }
    lanes
}

/// The work to do on the commits of late rows of several days, where
/// late rows are folded into their days ([`Policy::fold_late`]).
///
/// A commit with a file that is not small, which no merge of small files
/// takes again, is written again: each day's rows to files of their own
/// ([`crate::fold`]). So is a commit written longer ago than makes a file
/// old ([`Policy::old_after_ns`], by the clock and not by its rows, which
/// are old as they come), however small it is: the late rows of a table
/// few rows come to reach their days too, and a table that keeps its rows
/// for a time can let them go with their days. Until then the small ones
/// are put together as the policy has it, as late rows are where they are
/// not folded: a fold of each as it came would leave a day a file of a few
/// rows every time. Commits are folded together until they hold a merged
/// file's rows, in the order of their rows' times.
fn plan_mixed(commits: Vec<Commit>, policy: &Policy, what: Waiting, newest_ns: i64, now_ms: i64, busy: &HashSet<String>) -> Vec<Task> {
    let (small, after_ms) = (policy.target_rows / 2, policy.old_after_ns / 1_000_000);
    let rows_of = |commit: &Commit| commit.1.iter().map(|f| f.rows).sum::<u64>();
    let waited = |manifest: &ManifestRef| crate::iceberg::manifest_time_ms(&manifest.path).is_some_and(|written| now_ms.saturating_sub(written) > after_ms);
    let due = |commit: &Commit| what == Waiting::All || !commit.1.iter().all(|f| f.rows < small) || waited(&commit.0);
    let (mut fold, waiting): (Vec<Commit>, Vec<Commit>) = commits.into_iter().filter(|(_, files)| !files.is_empty()).partition(due);
    // What waits is all small: nothing of it is looked at for files of
    // days long past.
    let mut tasks = plan_alike(waiting, policy, what, newest_ns, busy, &[]);
    fold.retain(|(manifest, _)| !busy.contains(&manifest.path));
    fold.sort_by_key(|(manifest, files)| (files.iter().map(|f| f.min_ts_ns).min(), manifest.path.clone()));
    let task = |run: Vec<Commit>| fold_of(run.into_iter().map(|(manifest, files)| (manifest, files.as_ref().clone())).collect());
    let (mut run, mut rows): (Vec<Commit>, u64) = (Vec::new(), 0);
    for commit in fold {
        rows += rows_of(&commit);
        run.push(commit);
        if rows >= policy.target_rows {
            tasks.push(task(std::mem::take(&mut run)));
            rows = 0;
        }
    }
    if !run.is_empty() {
        tasks.push(task(run));
    }
    tasks
}

/// The fold of these commits' files.
pub(crate) fn fold_of(manifests: Vec<(ManifestRef, Vec<LiveFile>)>) -> Task {
    let mut files: Vec<LiveFile> = manifests.iter().flat_map(|(_, files)| files.iter().cloned()).collect();
    files.sort_by(|a, b| (a.min_ts_ns, &a.path).cmp(&(b.min_ts_ns, &b.path)));
    Task { manifests, outputs: vec![files], old: true, fold: true, bound: false }
}

/// A file of a gathered manifest, to the merges of old files: where it
/// stands among the commits in the order of their rows' times, and the
/// time of its newest row.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Wall {
    day: Option<i32>,
    min_ts_ns: i64,
    max_ts_ns: i64,
}

/// The files of the gathered manifests, in the order of their rows' times:
/// those of each lane apart from the rest, as the commits are planned
/// ([`planned`]).
type Walls = BTreeMap<Lane, Vec<Wall>>;

/// `commits` without those of gathered manifests, and what the files of
/// those are to the merges of old files, where the policy has such merges.
fn apart(commits: Vec<Commit>, policy: &Policy) -> (Walls, Vec<Commit>) {
    let (gathered, commits): (Vec<Commit>, Vec<Commit>) = commits.into_iter().partition(|(manifest, _)| crate::iceberg::is_gathered(&manifest.path));
    let mut walls = Walls::new();
    if policy.old_target_rows > 0 {
        for file in gathered.iter().flat_map(|(_, files)| files.iter()) {
            let wall = Wall { day: file.day, min_ts_ns: file.min_ts_ns, max_ts_ns: file.max_ts_ns };
            walls.entry(planned(lane_of(std::slice::from_ref(file)), policy)).or_default().push(wall);
        }
        walls.values_mut().for_each(|walls| walls.sort_unstable());
    }
    (walls, commits)
}

/// The commits no merge this policy plans takes, now or later, in the
/// order of their rows' times: what [`crate::upkeep::gather`] lists in
/// fewer manifests. Where files of days long past are not put together,
/// those are the commits whose files are not all small. Where they are,
/// [`old_runs`] says which. A commit a merge is reading (`busy`) is none
/// of them, nor is one of a gathered manifest, which is gathered already.
/// And where late rows are folded into their days, none of the commits of
/// late rows of several days is: each is written again in its time
/// ([`plan_mixed`]).
pub(crate) fn settled(commits: Vec<Commit>, policy: &Policy, newest_ns: i64, busy: &HashSet<String>) -> Vec<ManifestRef> {
    let (walls, commits) = apart(commits, policy);
    let none = Vec::new();
    let mut settled: Vec<Commit> = Vec::new();
    for (lane, commits) in lanes_of(commits, policy) {
        if lane == Lane::Mixed && policy.fold_late {
            continue;
        }
        let rest: Vec<Commit> = commits.into_iter().filter(|(_, files)| !files.is_empty() && !policy.waits(files)).collect();
        match policy.old_target_rows {
            0 => settled.extend(rest.into_iter().filter(|(manifest, _)| !busy.contains(&manifest.path))),
            _ => settled.extend(old_runs(rest, policy, Waiting::Wait, newest_ns, busy, walls.get(&lane).unwrap_or(&none)).1),
        }
    }
    settled.sort_by_key(|(manifest, files)| (files[0].day, files.iter().map(|f| f.min_ts_ns).min(), manifest.path.clone()));
    settled.into_iter().map(|(manifest, _)| manifest).collect()
}

/// The merges that put files of days long past together again
/// ([`Policy::old_target_rows`]). `commits` are those whose files are not
/// all small. Of them, those every file of which is under half the target,
/// of one day and old enough are taken in the order of their rows' times
/// and put together whenever they hold the target's rows; each merge makes
/// one file. A file such a merge made is over half the target and is not
/// taken again, so a row is written once more for this and once only. What
/// does not come to the target waits, unless nothing is to wait.
///
/// Only neighbours are put together: a commit that is not taken, one put
/// together already or one not old yet, ends the run before it. A file
/// that comes late to a stretch its neighbours have left, as one does
/// whose merge behind ingest ended after theirs, stays as it is: put with
/// the next files that wait it would make a file of two stretches weeks
/// apart, which a question about any day between them has to open.
///
/// A commit that holds a file of late rows beside others is left too, and
/// ends the run. One merge's commit can carry the files of several, a
/// late file among them; its files are not one stretch of time, and a
/// merged file holds late rows or none. Ten billion rows loaded before
/// this was so had one such commit put with its neighbours by the late
/// file's earliest time: a file of 49 million rows over 32 days.
fn plan_old(commits: Vec<Commit>, policy: &Policy, what: Waiting, newest_ns: i64, busy: &HashSet<String>, walls: &[Wall]) -> Vec<Task> {
    if policy.old_target_rows == 0 {
        return Vec::new();
    }
    let (groups, _, cut) = old_runs(commits, policy, what, newest_ns, busy, walls);
    groups
        .into_iter()
        .zip(cut)
        .map(|(group, cut)| {
            let mut files: Vec<LiveFile> = group.iter().flat_map(|(_, files)| files.iter().cloned()).collect();
            files.sort_by(|a, b| (a.min_ts_ns, &a.path).cmp(&(b.min_ts_ns, &b.path)));
            let bound = cut || kept_by_bytes(&files, policy, policy.old_target_rows);
            Task { manifests: group.into_iter().map(|(manifest, files)| (manifest, files.as_ref().clone())).collect(), outputs: vec![files], old: true, fold: false, bound }
        })
        .collect()
}

/// Whether the file a merge makes of `files` is one that its bytes keep
/// out of every later merge and its rows would not: half the bound on a
/// merged file's stored bytes or more, and fewer than half of `full` rows.
fn kept_by_bytes(files: &[LiveFile], policy: &Policy, full: u64) -> bool {
    let (rows, bytes) = files.iter().fold((0u64, 0u64), |(rows, bytes), file| (rows + file.rows, bytes.saturating_add(file.size)));
    policy.max_file_bytes > 0 && bytes >= policy.max_file_bytes / 2 && rows < full / 2
}

/// A group of commits a merge behind ingest is to take, as far as the
/// stored bytes of its files stay within `bound`: all of it where they
/// do, and else its first stretch that does and has two files or more,
/// in the table's order, which is then said to be cut short. What comes
/// after waits as it was, for the next plan: left in commits of their
/// own, where a second file made of them now would share its commit with
/// the first and be taken by no merge again. No commit here is past the
/// bound by itself ([`Policy::waits`]).
///
/// A commit of one file ahead of a commit that takes the run past the
/// bound is passed over at this plan. It is not at every plan: the commit
/// after it is within the bound by itself and has two files or more, so
/// it is merged now, into a file of half the bound or more that waits no
/// longer, and the next plan finds the one file beside what came after.
/// Two commits of one small file each are within the bound together, so
/// at the end one file at the most is left that waits.
fn within(group: Vec<Commit>, bound: u64) -> (Vec<Commit>, bool) {
    let bytes_of = |commit: &Commit| commit.1.iter().fold(0u64, |bytes, file| bytes.saturating_add(file.size));
    if bound == 0 || group.iter().fold(0u64, |bytes, commit| bytes.saturating_add(bytes_of(commit))) <= bound {
        return (group, false);
    }
    let (mut run, mut bytes): (Vec<Commit>, u64) = (Vec::new(), 0);
    for commit in group {
        let more = bytes_of(&commit);
        if bytes.saturating_add(more) > bound {
            if run.iter().map(|(_, files)| files.len()).sum::<usize>() > 1 {
                break;
            }
            run.clear();
            bytes = 0;
        }
        bytes += more;
        run.push(commit);
    }
    (run, true)
}

/// [`plan_old`]'s look at the commits: the runs to put together, and the
/// commits no merge of old files takes, now or later.
///
/// Those are, first, the commits that are what they are for good: one with
/// a file of half the target or more, with files of more days than one, or
/// with a late file beside others. And then the commits of a run that
/// ended short of the target at something that stays where it is: such a
/// commit once it is old, a file of a gathered manifest that is old
/// (`walls`), or the turn of a day. Nothing comes to stand between old
/// files, so the run does not grow. A run that ended at a commit a merge is
/// reading, or at one that is not old yet, may: its commits are not among
/// them.
fn old_runs(mut commits: Vec<Commit>, policy: &Policy, what: Waiting, newest_ns: i64, busy: &HashSet<String>, walls: &[Wall]) -> (Vec<Vec<Commit>>, Vec<Commit>, Vec<bool>) {
    let (limit, before) = (policy.old_target_rows / 2, newest_ns.saturating_sub(policy.old_after_ns));
    // Where merged files are bounded in bytes ([`Policy::max_file_bytes`]):
    // a file of half the bound or more is taken no more than one of half
    // the target's rows is, a run ends before the commit that would take
    // its files past the bound, and which runs ended so is said with them.
    let bound = policy.max_file_bytes;
    let bytes_of = |commit: &Commit| commit.1.iter().fold(0u64, |bytes, file| bytes.saturating_add(file.size));
    let (mut bytes, mut cut): (u64, Vec<bool>) = (0, Vec::new());
    commits.sort_by_key(|(manifest, files)| (files[0].day, files.iter().map(|f| f.min_ts_ns).min(), manifest.path.clone()));
    let count = |run: &[Commit]| run.iter().map(|(_, files)| files.len()).sum::<usize>();
    let (mut groups, mut settled): (Vec<Vec<Commit>>, Vec<Commit>) = (Vec::new(), Vec::new());
    let (mut run, mut rows): (Vec<Commit>, u64) = (Vec::new(), 0);
    let mut passed = 0;
    for commit in commits {
        let late = crate::batch::is_late(&commit.1[0].path);
        let fits = commit.1.iter().all(|f| f.rows < limit && f.day == commit.1[0].day && crate::batch::is_late(&f.path) == late);
        let fits = fits && !commit.1.iter().any(|f| crate::batch::is_full(&f.path));
        let fits = fits && (bound == 0 || (commit.1.iter().all(|f| f.size < bound / 2) && bytes_of(&commit) <= bound));
        let old = commit.1.iter().all(|f| f.max_ts_ns < before);
        let taken = fits && old && !busy.contains(&commit.0.path);
        // The files of gathered manifests that stand between the commit
        // before this one and this one: the first of them ended the run.
        let at = (commit.1[0].day, commit.1.iter().map(|f| f.min_ts_ns).min().unwrap_or(i64::MIN));
        let between = walls[passed..].iter().take_while(|wall| (wall.day, wall.min_ts_ns) <= at).count();
        let wall = walls.get(passed).filter(|_| between > 0);
        passed += between;
        // A merged file holds rows of one day: what is left of the day
        // before waits for more of that day.
        let turned = run.first().is_some_and(|(_, files)| files[0].day != commit.1[0].day);
        if wall.is_some() || !taken || turned {
            let left = std::mem::take(&mut run);
            let stays = match wall {
                Some(wall) => wall.max_ts_ns < before,
                None => turned || (!fits && old),
            };
            if what == Waiting::All && count(&left) > 1 {
                groups.push(left);
                cut.push(false);
            } else if stays {
                settled.extend(left);
            }
            (rows, bytes) = (0, 0);
        }
        if !taken {
            if !fits && !busy.contains(&commit.0.path) {
                settled.push(commit);
            }
            continue;
        }
        let more = bytes_of(&commit);
        if bound > 0 && !run.is_empty() && bytes.saturating_add(more) > bound {
            let full = std::mem::take(&mut run);
            if count(&full) > 1 {
                groups.push(full);
                cut.push(true);
            }
            (rows, bytes) = (0, 0);
        }
        rows += commit.1.iter().map(|f| f.rows).sum::<u64>();
        bytes = bytes.saturating_add(more);
        run.push(commit);
        if rows >= policy.old_target_rows {
            let full = std::mem::take(&mut run);
            if count(&full) > 1 {
                groups.push(full);
                cut.push(false);
            }
            (rows, bytes) = (0, 0);
        }
    }
    if what == Waiting::All && count(&run) > 1 {
        groups.push(run);
        cut.push(false);
    }
    (groups, settled, cut)
}

/// [`plan`], for commits that are all of late rows or all of the others.
/// `walls` are the files of gathered manifests among them.
fn plan_alike(commits: Vec<Commit>, policy: &Policy, what: Waiting, newest_ns: i64, busy: &HashSet<String>, walls: &[Wall]) -> Vec<Task> {
    let rows_of = |commit: &Commit| commit.1.iter().map(|f| f.rows).sum::<u64>();
    // Still to be merged: commits with files, none of them large, by its
    // rows or by its bytes, and not past the bound in bytes together
    // ([`Policy::waits`]). The rest are looked at for files of days long
    // past.
    let (mut waiting, rest): (Vec<Commit>, Vec<Commit>) = commits.into_iter().filter(|(_, files)| !files.is_empty()).partition(|(_, files)| policy.waits(files));
    waiting.retain(|(manifest, _)| !busy.contains(&manifest.path));
    let mut groups: Vec<Vec<Commit>> = Vec::new();
    loop {
        let sizes: Vec<(u64, usize)> = waiting.iter().rev().map(|commit| (rows_of(commit), commit.1.len())).collect();
        // The ranges count from the newest. Taken out from the newest end
        // of the list backwards, each leaves the places of the others.
        let count = waiting.len();
        let mut due: Vec<Range<usize>> = policy.due(&sizes).into_iter().map(|range| count - range.end..count - range.start).collect();
        if due.is_empty() {
            break;
        }
        due.sort_by_key(|range| std::cmp::Reverse(range.start));
        for range in due {
            groups.push(waiting.drain(range).collect());
        }
    }
    if what != Waiting::Wait {
        let waiting = if what == Waiting::Settle { to_settle(waiting) } else { waiting };
        let (mut run, mut rows): (Vec<Commit>, u64) = (Vec::new(), 0);
        for commit in waiting {
            rows += rows_of(&commit);
            run.push(commit);
            if rows >= policy.target_rows {
                groups.push(std::mem::take(&mut run));
                rows = 0;
            }
        }
        if run.iter().map(|(_, files)| files.len()).sum::<usize>() > 1 {
            groups.push(run);
        }
    }
    // A group's files come to no more stored bytes than a merged file may
    // have sources of ([`within`]): what the group is cut short by waits.
    let mut tasks: Vec<Task> = groups
        .into_iter()
        .map(|group| within(group, policy.max_file_bytes))
        .filter(|(group, cut)| !*cut || group.iter().map(|(_, files)| files.len()).sum::<usize>() > 1)
        .map(|(group, cut)| {
            let outputs = divide(group.iter().flat_map(|(_, files)| files.iter().cloned()).collect(), policy.target_rows);
            let bound = cut || outputs.iter().any(|files| kept_by_bytes(files, policy, policy.target_rows));
            Task { manifests: group.into_iter().map(|(manifest, files)| (manifest, files.as_ref().clone())).collect(), outputs, old: false, fold: false, bound }
        })
        .collect();
    tasks.extend(plan_old(rest, policy, what, newest_ns, busy, walls));
    tasks
}

pub fn run_merge(args: MergeArgs) -> Result<()> {
    let Some(store) = Store::open(&args.table, &args.region)? else { bail!("give the table's location, not null") };
    let mut runtime = tokio::runtime::Builder::new_multi_thread();
    if let Some(threads) = args.threads {
        runtime.worker_threads(threads.max(1));
    }
    let report = runtime.enable_all().build()?.block_on(merge_command(store, &args))?;
    println!("{report}");
    Ok(())
}

/// What `siglake merge` runs: [`merge_table`] and then, whether that
/// failed or not, the waits a program owes before it ends
/// ([`crate::sink::settling`]). It merges several groups of commits at
/// once and lets go of the others at the first that fails; what those
/// were sending is given up by tasks begun only then, and a process that
/// ended under them left their parts in the store.
pub(crate) async fn merge_command(store: Store, args: &MergeArgs) -> Result<serde_json::Value> {
    crate::sink::settling(merge_table(store, args)).await
}

/// Merge every run of commits whose files are all small. Returns what was
/// done, as a line of JSON.
pub async fn merge_table(store: Store, args: &MergeArgs) -> Result<serde_json::Value> {
    let started = Instant::now();
    // Whether indexes hold positions is the table's to say, and a merged
    // index holds them when its sources do.
    let options = TableOptions { shape: args.shape, partition: args.partition, ..Default::default() };
    let Some(mut table) = Table::open(store.clone(), options).await? else { bail!("there is no table at {}", store.url) };
    let before = (table.version(), table.manifests().len());

    // Which commits to merge, as the policy has it, and what it would
    // leave waiting unless told to.
    let policy = args.policy();
    let listed = table.list_files().await?;
    let files_before: usize = listed.iter().map(|files| files.len()).sum();
    let tasks: Vec<Task> = plan(table.manifests().iter().cloned().zip(listed).collect(), &policy, if args.no_leftovers { Waiting::Wait } else { Waiting::All });

    let planned = json!({
        "commits": tasks.iter().map(|t| t.manifests.len()).sum::<usize>(),
        "files": tasks.iter().flat_map(|t| &t.outputs).map(Vec::len).sum::<usize>(),
        "merged_files": tasks.iter().map(|t| t.outputs.len()).sum::<usize>(),
        "rows": tasks.iter().flat_map(|t| &t.outputs).flatten().map(|f| f.rows).sum::<u64>(),
        // Of those, the files of days long past put together again.
        "old_merges": tasks.iter().filter(|t| t.old).count(),
        "old_rows": tasks.iter().filter(|t| t.old).flat_map(|t| &t.outputs).flatten().map(|f| f.rows).sum::<u64>(),
    });
    if args.dry_run || tasks.is_empty() {
        return Ok(json!({"table": store.url, "files_before": files_before, "planned": planned, "merged": false}));
    }

    let column_stats = !args.no_column_stats;
    let (shape, fetches) = (args.shape, args.fetches.max(1));
    let mut merging = stream::iter(tasks)
        .map(|task| {
            let store = store.clone();
            async move {
                let mut added = Vec::with_capacity(task.outputs.len());
                for sources in &task.outputs {
                    let sources = sources.iter().cloned().map(|file| MergeSource { file, kept: None }).collect();
                    added.extend(merge_within(&store, sources, shape, column_stats, fetches).await?);
                }
                anyhow::Ok((task, added))
            }
        })
        .buffer_unordered(args.jobs.max(1));

    let (mut merged_files, mut source_files, mut rows, mut bytes, mut index_bytes, mut terms, mut commits, mut conflicts) = (0u64, 0u64, 0u64, 0u64, 0u64, 0u64, 0u64, 0u64);
    let (mut fetch_ns, mut splice_ns, mut index_ns, mut store_ns, mut commit_ns) = (0u64, 0u64, 0u64, 0u64, 0u64);
    let (mut file_list_ns, mut file_list_bytes) = (0u64, 0u64);
    let mut again_rows = 0u64;
    while let Some((task, added)) = merging.try_next().await.map_err(with_bound)? {
        for m in &added {
            merged_files += 1;
            source_files += m.sources as u64;
            rows += m.file.rows;
            bytes += m.file.size;
            index_bytes += m.index_bytes;
            terms += m.terms;
            fetch_ns += m.fetch_ns;
            splice_ns += m.splice_ns;
            again_rows += m.again_rows;
            index_ns += m.index_ns;
            store_ns += m.store_ns;
        }
        let files: Vec<DataFile> = added.into_iter().map(|m| m.file).collect();
        let t = Instant::now();
        let outcome = table.replace(&task.manifests, &files).await?;
        commit_ns += t.elapsed().as_nanos() as u64;
        commits += 1;
        conflicts += u64::from(outcome.conflicts);
        file_list_ns += outcome.file_list_ns;
        file_list_bytes = outcome.file_list_bytes;
    }
    let seconds = started.elapsed().as_secs_f64();
    let secs = |ns: u64| (ns as f64 / 1e9 * 1000.0).round() / 1000.0;
    Ok(json!({
        "table": store.url,
        "merged": true,
        "target_rows": args.target_rows,
        "old_target_rows": args.old_target_rows,
        "jobs": args.jobs,
        "version_before": before.0,
        "version": table.version(),
        "manifests_before": before.1,
        "manifests": table.manifests().len(),
        "files_before": files_before,
        "files": files_before as u64 - source_files + merged_files,
        "source_files": source_files,
        "merged_files": merged_files,
        "rows": rows,
        "rows_per_s": (rows as f64 / seconds).round(),
        "data_bytes": bytes,
        "index_bytes": index_bytes,
        "terms": terms,
        "commits": commits,
        "commit_conflicts": conflicts,
        "seconds": (seconds * 1000.0).round() / 1000.0,
        // Summed over the merges, which overlap.
        "fetch_seconds": secs(fetch_ns),
        "splice_seconds": secs(splice_ns),
        "rows_written_again": again_rows,
        "index_seconds": secs(index_ns),
        "store_seconds": secs(store_ns),
        "commit_seconds": secs(commit_ns),
        // Of the commits: the list of the table's files, written after each,
        // and the size of the last.
        "file_list_seconds": secs(file_list_ns),
        "file_list_bytes": file_list_bytes,
    }))
}

#[derive(clap::Args, Debug, Clone)]
pub struct FileListArgs {
    /// The table: file:///dir, s3://bucket/prefix or gs://bucket/prefix.
    #[arg(long)]
    pub table: SinkSpec,
    #[arg(long, default_value = "us-west-2")]
    pub region: String,
    #[arg(long, default_value = "otel")]
    pub shape: Shape,
    #[arg(long, default_value = "none")]
    pub partition: Partition,
    /// For a table without a catalog whose newest metadata file is lost,
    /// which every other command refuses: go on from this version, the
    /// newest that is left. What was committed since is out of the table,
    /// and upkeep deletes its files in time. Nothing is changed of a table
    /// that is not of --shape and --partition.
    #[arg(long)]
    pub go_on_from: Option<u64>,
}

/// Write the list of the files of the table's current version, which a
/// commit writes after itself: for a table committed to before there was
/// one, or by a release up to 1.0.2, whose lists have no sum.
pub fn run_file_list(args: FileListArgs) -> Result<()> {
    let Some(store) = Store::open(&args.table, &args.region)? else { bail!("give the table's location, not null") };
    // Whichever way this ends, the list's write under its fixed name is waited for first, where it was put off.
    let report = tokio::runtime::Builder::new_multi_thread().enable_all().build()?.block_on(crate::sink::settling(async {
        let started = Instant::now();
        let options = TableOptions { shape: args.shape, partition: args.partition, ..Default::default() };
        let lost = match args.go_on_from {
            Some(version) => Some(Table::go_on_from(&store, options, version).await?),
            None => None,
        };
        let Some(mut table) = Table::open(store.clone(), options).await? else { bail!("there is no table at {}", store.url) };
        let files: usize = table.list_files().await?.iter().map(|files| files.len()).sum();
        let bytes = table.put_file_list().await?;
        crate::iceberg::raise_hint(&store, table.version()).await?;
        Ok(json!({
            "lost_version": lost,
            "table": store.url,
            "version": table.version(),
            "manifests": table.manifests().len(),
            "files": files,
            "rows": table.total_rows(),
            "file_list_bytes": bytes,
            "seconds": (started.elapsed().as_secs_f64() * 1000.0).round() / 1000.0,
        }))
    }))?;
    println!("{report}");
    Ok(())
}

/// Divide files into merged files of about `target` rows each: in time
/// order, and never across days.
fn divide(mut files: Vec<LiveFile>, target: u64) -> Vec<Vec<LiveFile>> {
    files.sort_by(|a, b| (a.day, a.min_ts_ns, &a.path).cmp(&(b.day, b.min_ts_ns, &b.path)));
    let mut out: Vec<Vec<LiveFile>> = Vec::new();
    let mut start = 0;
    while start < files.len() {
        let day = files[start].day;
        let end = start + files[start..].iter().take_while(|f| f.day == day).count();
        let rows: u64 = files[start..end].iter().map(|f| f.rows).sum();
        // As many files as come nearest the target, all about the same size:
        // cut where the rows so far reach the next share of the whole.
        let parts = ((rows as f64 / target.max(1) as f64).round() as u64).max(1);
        let (mut taken, mut done, mut part) = (0u64, 0u64, Vec::new());
        for file in &files[start..end] {
            taken += file.rows;
            part.push(file.clone());
            if taken * parts >= rows * (done + 1) {
                out.push(std::mem::take(&mut part));
                done += 1;
            }
        }
        if !part.is_empty() {
            out.push(part);
        }
        start = end;
    }
    out
}

/// A source file and its index, fetched.
struct Source {
    file: LiveFile,
    data: Bytes,
    index: Option<Bytes>,
}

/// What [`build`] makes of its sources.
struct Built {
    data: Bytes,
    metadata: ParquetMetaData,
    /// The index file, with the number of terms it holds.
    index: Option<(Vec<u8>, u64)>,
    splice_ns: u64,
    index_ns: u64,
    again_rows: u64,
    /// Whether no merge is to take it again for its small row groups.
    full: bool,
}

/// The key of an object of the table, given its full location.
pub(crate) fn key_of(store: &Store, url: &str) -> Result<StorePath> {
    let relative = url.strip_prefix(store.url.trim_end_matches('/')).map(|r| r.trim_start_matches('/')).with_context(|| format!("{url} is outside the table location"))?;
    Ok(store.key(relative))
}

/// The bytes of an object of the table, given its full location.
async fn fetch(store: &Store, url: &str) -> Result<Bytes> {
    store.store.get(&key_of(store, url)?).await.with_context(|| format!("fetch {url}"))?.bytes().await.with_context(|| format!("read {url}"))
}

/// The footer of a data file whose bytes are at hand, with its page indexes.
pub(crate) fn footer_of(data: &Bytes, path: &str) -> Result<ParquetMetaData> {
    ParquetMetaDataReader::new().with_page_index_policy(PageIndexPolicy::Optional).parse_and_finish(data).with_context(|| format!("read the footer of {path}"))
}

/// What is read of a file's end before the length of its footer is known.
pub(crate) const FOOTER_READ: u64 = 1 << 20;

/// The footer of a data file in the store, with its page indexes, from the
/// file's last bytes: nothing of its rows is read. `first_read` is how many
/// of them are asked for before the footer's length is known.
pub(crate) async fn fetch_footer(store: &Store, url: &str, size: u64, first_read: u64) -> Result<ParquetMetaData> {
    let key = key_of(store, url)?;
    let mut tail = first_read.max(8).min(size);
    loop {
        let bytes = store.store.get_range(&key, size - tail..size).await.with_context(|| format!("fetch the end of {url}"))?;
        let mut reader = ParquetMetaDataReader::new().with_page_index_policy(PageIndexPolicy::Optional);
        match reader.try_parse_sized(&bytes, size) {
            Ok(()) => return reader.finish().with_context(|| format!("read the footer of {url}")),
            // The footer, or the page indexes before it, begin further back.
            Err(ParquetError::NeedMoreData(needed)) if needed as u64 > tail && needed as u64 <= size => tail = needed as u64,
            Err(err) => return Err(err).with_context(|| format!("read the footer of {url}")),
        }
    }
}

/// Merge `sources` and store what that makes: one file, or where one would
/// have more small row groups than a file is given ([`Together::most`]) as
/// many as hold them, of sources that follow one another each. That is known
/// once the sources' footers are read, and nothing is written before it is.
pub(crate) async fn merge_within(store: &Store, sources: Vec<MergeSource>, shape: Shape, column_stats: bool, fetches: usize) -> Result<Vec<Merged>> {
    merge_within_as(store, sources, shape, column_stats, fetches, &Streaming::default()).await
}

/// [`merge_within`], by what `how` says.
async fn merge_within_as(store: &Store, sources: Vec<MergeSource>, shape: Shape, column_stats: bool, fetches: usize, how: &Streaming) -> Result<Vec<Merged>> {
    let (mut made, mut left) = (Vec::new(), VecDeque::from([sources]));
    while let Some(sources) = left.pop_front() {
        match merge_files_as(store, sources.clone(), shape, column_stats, fetches, how).await {
            Err(err) if err.is::<Crowded>() => {
                let Crowded(files) = err.downcast()?;
                let mut sources = sources.into_iter();
                let apart: Vec<Vec<MergeSource>> = files.into_iter().map(|count| sources.by_ref().take(count).collect()).collect();
                left = apart.into_iter().chain(left).collect();
            }
            merged => made.push(merged?),
        }
    }
    Ok(made)
}

/// Merge `sources` and store the merged file and its index.
///
/// Sources whose bytes are all at hand, as a server's own fresh files are,
/// are merged in memory. Any other merge does not hold its rows: see
/// [`merge_streamed`].
async fn merge_files_as(store: &Store, sources: Vec<MergeSource>, shape: Shape, column_stats: bool, fetches: usize, how: &Streaming) -> Result<Merged> {
    if sources.iter().all(MergeSource::at_hand) {
        return merge_at_hand(store, sources, shape, column_stats, how.together).await;
    }
    merge_streamed(store, sources, shape, column_stats, fetches, how).await
}

/// [`merge_files_as`] a server does it.
#[cfg(test)]
pub(crate) async fn merge_files(store: &Store, sources: Vec<MergeSource>, shape: Shape, column_stats: bool, fetches: usize) -> Result<Merged> {
    merge_files_as(store, sources, shape, column_stats, fetches, &Streaming::default()).await
}

/// How a merge reads the sources that are not at hand and writes the file
/// it makes of them.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Streaming {
    /// A part of a source is read from the store in one request: row groups
    /// that follow one another, until they are this many bytes. A row group
    /// of more is a part by itself.
    pub(crate) part_bytes: u64,
    /// The bytes of its sources' rows a merge may hold, read from the store
    /// and not yet written.
    pub(crate) ahead_bytes: u64,
    /// The merged file goes to the store in parts of this many bytes,
    pub(crate) upload_bytes: usize,
    /// this many of them at once.
    pub(crate) uploads: usize,
    /// The merged index goes in parts of this many bytes, this many at once.
    /// Of both, larger parts and fewer at once where the sources are so
    /// many bytes that these would be more parts than an upload may have
    /// ([`Streaming::sized`]).
    pub(crate) index_upload_bytes: usize,
    pub(crate) index_uploads: usize,
    /// A source's index of this many bytes or fewer is fetched whole: of
    /// one so small as much is at hand when it is read by parts, for many
    /// more requests.
    pub(crate) whole_index_bytes: u64,
    /// A section of a source's index is asked of the store a sixteenth at a
    /// time, in requests of no fewer bytes than the first of these and no
    /// more than the second.
    pub(crate) index_step_bytes: (u64, u64),
    /// Which row groups are written again and not copied.
    pub(crate) together: Together,
    /// Where the sections of a merged index that cannot go out as they are
    /// made wait their turn, in files that have no name. In memory when
    /// there is no such place.
    pub(crate) scratch: Option<&'static std::path::Path>,
}

impl Default for Streaming {
    fn default() -> Self {
        use std::sync::atomic::Ordering::Relaxed;
        Streaming { part_bytes: 16 << 20, ahead_bytes: AHEAD_BYTES.load(Relaxed), upload_bytes: 16 << 20, uploads: UPLOADS.load(Relaxed), index_upload_bytes: 8 << 20, index_uploads: 4, whole_index_bytes: 4 << 20, index_step_bytes: (256 << 10, 4 << 20), together: Together::default(), scratch: scratch() }
    }
}

/// What a merge of this process reads ahead of its sources' rows, and the
/// parts of the file it makes that go to the store at once: see
/// [`set_held`].
static AHEAD_BYTES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(64 << 20);
static UPLOADS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(4);

/// Change what this process's merges hold of rows ([`Streaming::held_bytes`]):
/// the bytes read ahead (64 MiB) and the parts of 16 MiB sent at once (4).
/// Less of either is less memory a merge under way, and the planner, which
/// counts what its merges hold, lets as many more run at once as then fit;
/// a merge may take longer, since less is on its way to and from the store
/// at any moment. Counts when it is said before the first merge.
///
/// Measured with a compactor doing every merge of a billion rows as they
/// were loaded: at 256 MiB and 8 parts it held 2,612 MiB at most, at
/// 64 MiB and 4 parts 1,972, for no more processor time and with no rows
/// left waiting any longer; at 16 MiB and 2 parts it held no less, more
/// merges being under way at once.
pub fn set_held(ahead_bytes: Option<u64>, uploads: Option<usize>) {
    use std::sync::atomic::Ordering::Relaxed;
    if let Some(bytes) = ahead_bytes {
        AHEAD_BYTES.store(bytes.max(1), Relaxed);
    }
    if let Some(uploads) = uploads {
        UPLOADS.store(uploads.max(1), Relaxed);
    }
}

/// Which of its sources' row groups a merge writes again.
///
/// A row group is copied as it is, which costs a merge nothing a row. But a
/// table fed slowly is written in files of a few hundred or a few thousand
/// rows, and copied they stay groups of that many for good: each with its
/// own dictionaries and pages, which take more bytes a row, and its own
/// entry in the footer. So small row groups that follow one another are
/// read and written again as one, their rows in the order they had. That
/// is the order the index numbers them in, so the index is merged as it
/// would have been; the rows of such a group are no longer in the order
/// of their columns, and the file does not say they are.
///
/// Few rows are not always few bytes. A span that carries what a model was
/// asked and what it said is kilobytes stored where a log line is tens of
/// bytes, and a few thousand of them are a row group as large as is good.
/// A reader asks the store for a row group's column in one request and
/// unpacks it on one thread, so what it does at once is in as many pieces
/// as there are row groups, and each takes as long as its bytes. So a row
/// group is small only when it is few rows and few stored bytes as well,
/// by what its file's footer says of it, and small ones are put together
/// until they are either the rows or the stored bytes of a full one.
///
/// And few stored bytes are not always few of a batch: what a resource says
/// is stored once for all its rows, and is each row's own when it is read. A
/// name of a megabyte over 3,000 records was three files of a kilobyte, put
/// together as one row group of which that column could be read by nobody,
/// neither a question nor the next merge, since the rows read at one time
/// ([`room::READ_ROWS`]) held more than a column does. So a row group one of whose
/// columns is long once it is read is copied too, and none is put beside
/// others where the rows read at one time would hold more than a batch.
///
/// Such row groups stay as many as they came, however few bytes they are,
/// and each is some kilobytes of its file's footer: a sender of requests of
/// a few kilobytes, each of a name of megabytes over some thousands of
/// records, had them gathered into one file of any number of row groups,
/// whose footer every question about any of its rows reads whole. So a file
/// is made with so many small ones and no more (`most`). A merge whose
/// sources have more makes more files ([`merge_within`]), and a file with
/// half as many or more is as large as such a file gets: it is named so
/// ([`crate::batch::is_full`]) and no merge takes it again, so nothing is
/// copied for ever.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct Together {
    /// A row group of fewer rows than this, and of fewer stored bytes than
    /// `small_bytes`, is small. At 0 none is, and every row group is
    /// copied.
    pub(crate) small_rows: usize,
    /// See `small_rows`.
    pub(crate) small_bytes: u64,
    /// Small row groups become groups of about this many rows, or of about
    /// `bytes` stored bytes where that is fewer rows.
    pub(crate) rows: usize,
    /// See `rows`.
    pub(crate) bytes: u64,
    /// The most a column holds of the rows read at one time, in a row group
    /// made so. One that holds more than half as much is not small, nor one
    /// whose footer does not say.
    pub(crate) held: u64,
    /// The most row groups of few rows and few stored bytes ([`FEW_ROWS`],
    /// [`SMALL_GROUP_BYTES`]) that a file of more than one source is made
    /// with.
    pub(crate) most: usize,
}

impl Together {
    /// Every row group copied as it is.
    #[cfg(test)]
    pub(crate) const NONE: Together = Together { small_rows: 0, small_bytes: 0, rows: 0, bytes: 0, held: u64::MAX, most: usize::MAX };

    /// By rows alone, whatever the bytes: `small_rows` a small one,
    /// `rows` a full one.
    #[cfg(test)]
    pub(crate) const fn by_rows(small_rows: usize, rows: usize) -> Together {
        Together { small_rows, small_bytes: u64::MAX, rows, bytes: u64::MAX, held: u64::MAX, most: usize::MAX }
    }
}

/// The most small row groups of a merged file ([`Together::most`]). Of a
/// table of log records each is 1.7 KB of the footer, so these are under two
/// megabytes of it. An ordinary table does not come near it: a merge leaves a
/// row group small where a column of it holds over half a GiB once it is
/// read, and as many as these are half a terabyte of one column, where forty
/// million rows of a resource that says 8 KB of itself are 300 GiB. Large
/// row groups are not counted: they are bounded by a file's rows and bytes,
/// 16,384 of 8 MiB being 128 GiB.
const SMALL_GROUPS_MOST: usize = 1024;

/// The rows under which a row group is one of few ([`Together::most`]),
/// whatever a process is told of those it puts together.
const FEW_ROWS: usize = 1 << 16;

/// The stored bytes a row is taken to be at the most where its row group
/// is judged by its rows alone: about twice what a log line of the hard
/// corpus is stored at. Row groups of longer rows come to the bytes below
/// before they come to the rows.
const ROW_BYTES: u64 = 128;

/// The stored bytes under which a row group of few rows is small
/// ([`Together`]): 8 MiB, what 65,536 rows of [`ROW_BYTES`] are. Of spans
/// of 7 kB stored each, a table in row groups of 8 MiB and of 16 MiB
/// answered a question that reads every span's attributes in 3.3 s and
/// 3.4 s, and the same row groups put together into ones of 64 MiB in
/// 5.1 s and 5.0 s, for ten times the merge's processor time: a row group
/// that size is left as it is. One of 4 MiB answered in 3.5 s and took
/// 13% more of the store than one of 57 MiB.
const SMALL_GROUP_BYTES: u64 = (1 << 16) * ROW_BYTES;

/// The stored bytes of a full row group that small ones are put together
/// into ([`Together`]): 32 MiB, what 262,144 rows of [`ROW_BYTES`] are. A
/// reader has a row group's column from the store in one request, at
/// some 85 MiB/s, and unpacks it on one thread, so the largest row group
/// of a table is time no other can take off a question: the question
/// above took 4.0 s in the row groups of 57 MiB a server writes of such
/// spans, 7.3 s in ones of 176 MiB, 12 s at 536 MiB, and 33 s in the two
/// of 1.8 GiB that putting them together by their rows alone made.
const GROUP_BYTES: u64 = (1 << 18) * ROW_BYTES;

impl Default for Together {
    fn default() -> Self {
        Together { small_rows: SMALL_GROUP_ROWS.load(std::sync::atomic::Ordering::Relaxed), small_bytes: SMALL_GROUP_BYTES, rows: 1 << 18, bytes: GROUP_BYTES, held: BATCH_BYTES as u64, most: SMALL_GROUPS_MOST }
    }
}

/// See [`set_small_group_rows`].
static SMALL_GROUP_ROWS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(1 << 16);

/// Change the rows under which this process's merges take a row group to
/// be small ([`Together`]; 65,536), or with 0 have them copy every row
/// group as it is. Counts when it is said before the first merge.
pub fn set_small_group_rows(rows: usize) {
    SMALL_GROUP_ROWS.store(rows, std::sync::atomic::Ordering::Relaxed);
}

static SCRATCH: std::sync::OnceLock<Option<std::path::PathBuf>> = std::sync::OnceLock::new();

/// The directory in its log's (`--wal-dir`) that a server puts by in where
/// nobody named one ([`set_scratch`]). Its files have no names: no start
/// takes it for a part of the log.
pub const SCRATCH_IN_LOG: &str = "merge-scratch";

/// Name the directory this process's merges put by what they cannot send
/// yet ([`Streaming::scratch`]), or say that there is none. Counts when it
/// is said before the first merge; without it the directory is one in the
/// system's place for temporary files, which on some systems is held in
/// memory: there a directory on a disk is to be named.
pub fn set_scratch(dir: Option<std::path::PathBuf>) {
    let _ = SCRATCH.set(dir.and_then(usable));
}

pub(crate) fn scratch() -> Option<&'static std::path::Path> {
    SCRATCH.get_or_init(|| usable(std::env::temp_dir().join("siglake-scratch"))).as_deref()
}

/// What a server's log may come to on its disk, which what merges and folds
/// put by there leaves it ([`room_beside`]).
#[derive(Clone, Copy, Debug, Default)]
pub struct Reserve {
    /// The most bytes its rows not yet committed may have behind them
    /// (`--max-uncommitted-mb`), and the count of what they have now.
    pub most: u64,
    /// What the log's disk had for it when the server started: what was
    /// free there and what the log held. A sixteenth of it is kept besides.
    pub start: u64,
    /// The most bytes of requests the server holds before they wait
    /// (`--max-segments`, as the server says it): the log's segments that
    /// are in no batch yet, and so in no count, come to no more.
    pub unplaced: u64,
    /// What the workers' open batches may hold (`--batch-mb` for each):
    /// the log behind them, and behind a batch that waits for its place, is
    /// in no count either.
    pub batches: u64,
}

/// A server's log on the disk that merges and folds put by on, where they
/// share one ([`set_beside_log`]).
struct BesideLog {
    /// The file system of the log's directory.
    device: u64,
    reserve: Reserve,
    metrics: std::sync::Arc<crate::metrics::Metrics>,
}

static BESIDE_LOG: std::sync::Mutex<Option<BesideLog>> = std::sync::Mutex::new(None);

/// For the tests: directories taken to be beside a log, each with what
/// [`BESIDE_LOG`] says of it, so that no other test's are.
#[cfg(test)]
#[allow(clippy::type_complexity)]
pub(crate) static BESIDE_LOG_FOR: std::sync::Mutex<Vec<(std::path::PathBuf, Reserve, std::sync::Arc<crate::metrics::Metrics>)>> = std::sync::Mutex::new(Vec::new());

/// For the tests that look at what is given beside a log, which is the
/// process's: one at a time.
#[cfg(test)]
pub(crate) static BESIDE_TESTS: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// What the merges and folds under way have been given of the room to put
/// by beside a log ([`PutBy`]), and what of the room of a disk that no log
/// of this process is on.
static PUT_BY_GIVEN: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static PUT_BY_ELSEWHERE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Held from a look at the room to put by until what was taken of it is
/// given ([`taking`]).
static TAKING: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// Held while a merge or a fold looks at the room to put by and is given
/// what it takes of it, so that two do not both take the same room.
pub(crate) fn taking() -> std::sync::MutexGuard<'static, ()> {
    TAKING.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// For the tests: directories whose merges and folds wait this long
/// between their look at the room and the giving of it.
#[cfg(test)]
pub(crate) static PAUSE_AFTER_LOOK: std::sync::Mutex<Vec<(std::path::PathBuf, std::time::Duration)>> = std::sync::Mutex::new(Vec::new());

/// For the tests: the wait a merge or a fold that looked at the room in
/// `dir` makes before it is given its part, where one was said.
#[cfg(test)]
pub(crate) fn pause_after_look(dir: &std::path::Path) {
    let pause = PAUSE_AFTER_LOOK.lock().unwrap_or_else(std::sync::PoisonError::into_inner).iter().find(|(paused, _)| dir.starts_with(paused)).map(|(_, pause)| *pause);
    if let Some(pause) = pause {
        std::thread::sleep(pause);
    }
}

/// Say that this process's log is in `log` and may come to what `reserve`
/// says. What merges and folds put by on the same file system then leaves
/// the log its room ([`room_to_put_by`]): a log that cannot be written to
/// ends the server.
pub fn set_beside_log(log: &std::path::Path, reserve: Reserve, metrics: std::sync::Arc<crate::metrics::Metrics>) {
    if let Some(device) = device_of(log) {
        *BESIDE_LOG.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(BesideLog { device, reserve, metrics });
    }
}

/// For the tests: no log is beside what this process puts by any more, as
/// before [`set_beside_log`].
#[cfg(test)]
pub(crate) fn no_log_beside() {
    *BESIDE_LOG.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = None;
}

/// The file system `dir` is on: that of the nearest directory above it that
/// is there.
fn device_of(dir: &std::path::Path) -> Option<u64> {
    use std::os::unix::fs::MetadataExt;
    dir.ancestors().find_map(|dir| std::fs::metadata(dir).ok()).map(|meta| meta.dev())
}

/// Where `dir` is on the file system of the server's log: what the log may
/// come to there, and the server's counts.
pub(crate) fn beside_log(dir: &std::path::Path) -> Option<(Reserve, std::sync::Arc<crate::metrics::Metrics>)> {
    #[cfg(test)]
    if let Some((_, reserve, metrics)) = BESIDE_LOG_FOR.lock().unwrap_or_else(std::sync::PoisonError::into_inner).iter().find(|(beside, ..)| dir.starts_with(beside)) {
        return Some((*reserve, metrics.clone()));
    }
    let beside = BESIDE_LOG.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let log = beside.as_ref()?;
    (device_of(dir) == Some(log.device)).then(|| (log.reserve, log.metrics.clone()))
}

/// The room a log that may come to `reserve` and has `now` bytes behind
/// rows not yet committed leaves what is put by on its disk, `free` bytes
/// of it free, where merges and folds under way were given `given` of it:
/// what is free, less what the log may still come to, less what was given.
/// The log may still come to its most less what it has; and, in no count,
/// for its segments in no batch yet what the server holds of requests or a
/// sixteenth of what the disk had for the log at the start, whichever is
/// more, and what the workers' open batches hold.
fn room_beside(reserve: Reserve, free: u64, now: u64, given: u64) -> u64 {
    free.saturating_sub(reserve.most.saturating_sub(now) + reserve.unplaced.max(reserve.start / 16) + reserve.batches).saturating_sub(given)
}

/// What may be put by in `dir` now: where it is on the file system of the
/// server's log, what [`room_beside`] leaves; elsewhere, what is free there
/// less what the merges and folds under way were given of it. What those
/// have written by now is taken off twice, as it is no longer free either:
/// it is the lesser fault, on a disk that has little left. None where that
/// cannot be told.
pub(crate) fn room_to_put_by(dir: &std::path::Path) -> Option<u64> {
    let (_, free) = crate::wal::disk(dir)?;
    match beside_log(dir) {
        Some((reserve, metrics)) => Some(room_beside(reserve, free, metrics.uncommitted_log_bytes.load(std::sync::atomic::Ordering::Relaxed), PUT_BY_GIVEN.load(std::sync::atomic::Ordering::Relaxed))),
        None => Some(free.saturating_sub(PUT_BY_ELSEWHERE.load(std::sync::atomic::Ordering::Relaxed))),
    }
}

/// Room given to a merge or a fold to put by in, until it ends, and the
/// count of what was given where that is.
pub(crate) struct PutBy(u64, &'static std::sync::atomic::AtomicU64);

impl PutBy {
    /// `bytes` of it in `dir`.
    pub(crate) fn given(dir: &std::path::Path, bytes: u64) -> PutBy {
        let of = match beside_log(dir) {
            Some(_) => &PUT_BY_GIVEN,
            None => &PUT_BY_ELSEWHERE,
        };
        of.fetch_add(bytes, std::sync::atomic::Ordering::Relaxed);
        PutBy(bytes, of)
    }
}

impl PutBy {
    /// What it was given.
    pub(crate) fn bytes(&self) -> u64 {
        self.0
    }
}

impl Drop for PutBy {
    fn drop(&mut self) {
        self.1.fetch_sub(self.0, std::sync::atomic::Ordering::Relaxed);
    }
}

/// Where a merge whose index sections come to `bytes` at the most puts
/// them by: in `scratch`, with room given for them there, where there is
/// that room; or in memory where there is not, beside the log, counted.
fn put_by_for(scratch: Option<&std::path::Path>, bytes: u64) -> (Option<&std::path::Path>, Option<PutBy>) {
    let Some(dir) = scratch else { return (None, None) };
    let _taking = taking();
    let room = room_to_put_by(dir);
    #[cfg(test)]
    pause_after_look(dir);
    match (room, beside_log(dir)) {
        (Some(room), Some((_, metrics))) if room < bytes => {
            if metrics.merges_put_by_in_memory.fetch_add(1, std::sync::atomic::Ordering::Relaxed) == 0 {
                eprintln!(
                    "a merge holds in memory what it would have put by in {}: the {} MiB it may need there are more than the disk has beside what the server's log may come to (siglake_merges_put_by_in_memory counts such merges; --scratch-dir on another disk leaves the log its own)",
                    dir.display(),
                    bytes >> 20
                );
            }
            (None, None)
        }
        _ => (Some(dir), Some(PutBy::given(dir, bytes))),
    }
}

/// `dir` if a file can be made in it. If not there is no such place, and
/// merges hold in memory what they would have put by: said once, here.
fn usable(dir: std::path::PathBuf) -> Option<std::path::PathBuf> {
    match index::can_put_by(&dir) {
        Ok(()) => {
            if in_memory(&dir) {
                eprintln!("{} is held in memory by this system (tmpfs): what merges put by there is memory all the same. Name a directory on a disk with --scratch-dir", dir.display());
            }
            Some(dir)
        }
        Err(err) => {
            eprintln!("merges will hold in memory what they would have put by in {}: {err:#}", dir.display());
            None
        }
    }
}

/// Whether `dir` is on a file system the kernel keeps in memory, as far as
/// can be told: what is written there is not on a disk at all.
pub(crate) fn in_memory(dir: &std::path::Path) -> bool {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::ffi::OsStrExt;
        let Ok(path) = std::ffi::CString::new(dir.as_os_str().as_bytes()) else { return false };
        // SAFETY: `path` is a C string, and `of` is a statfs for the call
        // to fill, read only when the call says it did.
        let mut of: libc::statfs = unsafe { std::mem::zeroed() };
        if unsafe { libc::statfs(path.as_ptr(), &mut of) } != 0 {
            return false;
        }
        // tmpfs and ramfs, by the numbers the kernel names them with.
        matches!(of.f_type as u32, 0x0102_1994 | 0x8584_58f6)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = dir;
        false
    }
}

/// What a store takes of an object sent in parts, S3 and Google Cloud
/// Storage alike: 10,000 parts, none of more than 5 GiB, and an object of
/// 5 TiB at the most.
const PARTS_MOST: u64 = 10_000;
const PART_BYTES_MOST: u64 = 5 << 30;
const OBJECT_BYTES_MOST: u64 = 5 << 40;

/// The parts that hold the largest object a store takes: 549,755,814 bytes
/// each, 524.3 MiB. No object outgrows 10,000 of them.
const PART_BYTES_ENOUGH: u64 = OBJECT_BYTES_MOST.div_ceil(PARTS_MOST);

/// The parts an object is sent in, and how many at once, where what it is
/// made of is `sources` stored bytes and the settings are parts of `base`
/// bytes, `uploads` at once.
///
/// The settings' own parts while 10,000 of them hold twice the sources'
/// bytes, and past that parts of a ten-thousandth of twice the sources'
/// bytes. A merged file is its sources' row groups copied, which are the
/// same bytes, and those written again, which may come to more bytes or to
/// fewer: twice the sources is room for that. So the file a merge makes of
/// sources of over 78.125 GiB goes in parts of more than 16 MiB, and
/// whatever it comes to, up to twice its sources, goes in 10,000 parts or
/// fewer. No part is larger than holds the store's largest object in
/// 10,000, which nothing outgrows, nor than a part may be. A file that
/// comes to more than its parts hold all the same is not sent on
/// ([`Outgrown`]).
///
/// What is held of parts ([`Streaming::held_bytes`]) stays what the
/// settings had it, as far as fewer parts at once keep it so, and no fewer
/// at once than two: a request moves some 85 MiB/s, and a merge that reads
/// its sources through one request at a time is not to wait on its
/// sending. Past that it is four parts.
fn sent_in(base: usize, uploads: usize, sources: u64) -> (usize, usize) {
    let wanted = sources.saturating_mul(2).div_ceil(PARTS_MOST).min(PART_BYTES_ENOUGH);
    let bytes = wanted.max(base as u64).min(PART_BYTES_MOST).max(1);
    let held = (uploads as u64 + 2).saturating_mul(base as u64);
    let at_once = (held / bytes).saturating_sub(2).clamp(uploads.clamp(1, 2) as u64, uploads.max(1) as u64);
    (bytes as usize, at_once as usize)
}

/// What a merge ends with whose file, or whose index, came to more bytes
/// than the parts it was being sent in hold: its sources said too little of
/// it ([`sent_in`]). Nothing of it is in the store, and it is made again
/// in parts that hold whatever a store takes ([`Streaming::regrown`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Outgrown {
    data: bool,
    index: bool,
}

impl std::fmt::Display for Outgrown {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let what = match (self.data, self.index) {
            (true, true) => "file and its index",
            (false, true) => "index",
            _ => "file",
        };
        write!(f, "the merged {what} came to more than the {PARTS_MOST} parts an upload may have")
    }
}

impl std::error::Error for Outgrown {}

tokio::task_local! {
    /// What the merges of old files under way are counted to need together
    /// ([`crate::merger::need_of`]), on the task of each of them.
    pub(crate) static NEEDED: Arc<std::sync::atomic::AtomicU64>;
}

/// What a merge made again in larger parts holds beyond what its plan
/// counted for it ([`Streaming::regrown`]): up to four parts of 524.3 MiB
/// where the plan had six of 16 MiB. No plan can say which merge will
/// outgrow its parts, so it is counted when it happens, with what the
/// merges of old files need together and for as long as the merge lasts, and
/// its threads: no other begins into the memory this one has taken. Those already
/// under way are not stopped. Of a merge nobody counts, nothing.
struct More(Option<(Arc<std::sync::atomic::AtomicU64>, u64)>);

impl More {
    fn than(planned: &Streaming, larger: &Streaming, indexes: &[u64]) -> More {
        let held = |how: &Streaming| how.held_bytes().saturating_add(how.index_held_bytes(indexes.iter().copied()));
        let more = held(larger).saturating_sub(held(planned));
        let counted = NEEDED.try_with(|needed| {
            needed.fetch_add(more, std::sync::atomic::Ordering::Relaxed);
            (needed.clone(), more)
        });
        More(counted.ok())
    }
}

impl Drop for More {
    fn drop(&mut self) {
        if let Some((needed, more)) = &self.0 {
            needed.fetch_sub(*more, std::sync::atomic::Ordering::Relaxed);
        }
    }
}

impl Streaming {
    /// These settings for a merge whose sources are `data` stored bytes and
    /// their indexes `index`: the same, with the parts the merged file and
    /// the merged index are sent in, and how many at once, as those bytes
    /// ask ([`sent_in`]).
    pub(crate) fn sized(mut self, data: u64, index: u64) -> Streaming {
        (self.upload_bytes, self.uploads) = sent_in(self.upload_bytes, self.uploads, data);
        (self.index_upload_bytes, self.index_uploads) = sent_in(self.index_upload_bytes, self.index_uploads, index);
        self
    }

    /// [`Streaming::sized`] for a merge of `sources`, by what the table
    /// says of them.
    pub(crate) fn sized_for<'a>(self, sources: impl Iterator<Item = &'a LiveFile>) -> Streaming {
        let (mut data, mut index) = (0u64, 0u64);
        for file in sources {
            data = data.saturating_add(file.size);
            index = index.saturating_add(file.index.as_ref().map_or(0, |index| index.size));
        }
        self.sized(data, index)
    }

    /// These settings for a merge made again because what it made outgrew
    /// its parts: for the file, the index or both, as `outgrown` says,
    /// parts that hold the largest object a store takes, two at once at the
    /// most. Nothing when the parts were that already: what the merge makes
    /// is more than a store takes, and making it again mends nothing.
    fn regrown(&self, outgrown: Outgrown) -> Option<Streaming> {
        let enough = PART_BYTES_ENOUGH as usize;
        let mut larger = *self;
        if outgrown.data && self.upload_bytes < enough {
            (larger.upload_bytes, larger.uploads) = (enough, self.uploads.clamp(1, 2));
        }
        if outgrown.index && self.index_upload_bytes < enough {
            (larger.index_upload_bytes, larger.index_uploads) = (enough, self.index_uploads.clamp(1, 2));
        }
        (larger.upload_bytes != self.upload_bytes || larger.index_upload_bytes != self.index_upload_bytes).then_some(larger)
    }

    /// The most a merge holds of rows at one time: what is read ahead, the
    /// part being filled, the one waiting, and those on their way.
    pub(crate) fn held_bytes(&self) -> u64 {
        self.ahead_bytes + (self.uploads as u64 + 2) * self.upload_bytes as u64
    }

    /// The most a merge is taken to hold of indexes, given the sizes of its
    /// sources': the parts of the merged one being filled, waiting and on
    /// their way; of each source all of a small one, and of a larger one
    /// what is at hand and on its way of its four sections, taken as a
    /// quarter of the index each; and the sections of the merged index that
    /// wait their turn, which are under half of it, wherever they are put
    /// by: counted as nothing where they were put by on a disk, they ended a
    /// server of one worker in 3 GiB sent rows that do not compress, which
    /// went on with them counted. The buckets of a source's keys are read
    /// the same way, before its sections and in steps no longer than theirs,
    /// and the merged file's keys are put by and let go before a section
    /// waits.
    pub(crate) fn index_held_bytes(&self, sources: impl Iterator<Item = u64>) -> u64 {
        let (least, most) = self.index_step_bytes;
        let (mut ahead, mut all) = (0u64, 0u64);
        for size in sources {
            let step = (size / 64).clamp(least.max(1), most.max(least).max(1));
            ahead += if size <= self.whole_index_bytes { size } else { size.min(4 * (AHEAD as u64 + 1) * step) };
            all += size;
        }
        let sent = if all > 0 { (self.index_uploads as u64 + 2) * self.index_upload_bytes as u64 } else { 0 };
        sent + ahead + all / 2
    }
}

/// A part of a source file's bytes: those from `base` on.
pub(crate) struct Window {
    base: u64,
    bytes: Bytes,
    /// Its room among the bytes a merge may read ahead, given back when the
    /// part is let go.
    _room: Option<OwnedSemaphorePermit>,
}

impl Window {
    pub(crate) fn whole(bytes: Bytes) -> Window {
        Window { base: 0, bytes, _room: None }
    }

    /// The bytes of a file from `base` on, as far as `bytes` go.
    pub(crate) fn at(base: u64, bytes: Bytes) -> Window {
        Window { base, bytes, _room: None }
    }

    /// The same bytes for another to read, their room still this one's.
    pub(crate) fn view(&self) -> Window {
        Window { base: self.base, bytes: self.bytes.clone(), _room: None }
    }

    /// The bytes from `start` on: `length` of them, or all there are.
    fn from(&self, start: u64, length: Option<usize>) -> parquet::errors::Result<Bytes> {
        let outside = || ParquetError::General(format!("byte {start} is outside the part of the file at hand, {} bytes from {}", self.bytes.len(), self.base));
        let from = start.checked_sub(self.base).map(|from| from as usize).filter(|from| *from <= self.bytes.len()).ok_or_else(|| outside())?;
        let to = match length {
            Some(length) => from.checked_add(length).filter(|to| *to <= self.bytes.len()).ok_or_else(|| outside())?,
            None => self.bytes.len(),
        };
        Ok(self.bytes.slice(from..to))
    }
}

impl Length for Window {
    fn len(&self) -> u64 {
        self.base + self.bytes.len() as u64
    }
}

impl ChunkReader for Window {
    type T = bytes::buf::Reader<Bytes>;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        Ok(self.from(start, None)?.reader())
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        self.from(start, Some(length))
    }
}

/// A source of a merge that does not hold its rows: its footer, and its
/// index as far as it was read.
struct Opened {
    file: LiveFile,
    /// Its bytes, when they were at hand.
    data: Option<Bytes>,
    footer: ParquetMetaData,
    index: Option<IndexAt>,
}

/// A source's index as a merge is given it: all of it, or its end, with the
/// rest in the store.
enum IndexAt {
    Whole(Bytes),
    Store(Remote),
}

impl IndexAt {
    /// Its directory, of a file of `rows` rows, and the columns it says it
    /// holds the values of: what a merge has of a source before it reads
    /// anything of it ([`past_positions`], [`said_by_all`]).
    fn said(&self, named: &str, rows: u64) -> Result<(Directory, Option<String>)> {
        match self {
            IndexAt::Whole(file) => {
                let head = Head::of_file(named, file, rows)?;
                Ok((head.directory, fields_of(&head.meta)))
            }
            IndexAt::Store(remote) => {
                let directory = Head::directory(&remote.meta, &remote.directory, &remote.trailer, rows).with_context(|| format!("read the index {named}"))?;
                Ok((directory, fields_of(&remote.meta)))
            }
        }
    }
}

/// What a merge calls the index of `file` where it says what is wrong.
fn index_of(file: &LiveFile) -> Arc<str> {
    file.index.as_ref().map_or_else(|| format!("of {}", file.path), |index| index.path.clone()).into()
}

/// The end of an index file in the store: what says where the rest is.
struct Remote {
    key: StorePath,
    /// What the file's footer says of the index, and where the index begins
    /// in the file.
    meta: serde_json::Value,
    blob_at: u64,
    trailer: Trailer,
    directory: Bytes,
    /// The keys' table and where their buckets lie in the file, when it
    /// holds keys, and what its footer says they are of. The buckets stay
    /// in the store: a merge reads them as it walks them.
    keys: Option<(Bytes, Range<u64>)>,
    keys_of: Option<(Option<String>, String)>,
}

/// What is read of an index file's end when the table does not say where
/// its directory begins.
const INDEX_END_READ: u64 = 1 << 20;

/// What the last bytes of an index file say, `end` being those bytes of a
/// file of `size`: the index's directory and where the keys are. When they
/// do not reach back far enough, how many of the file's last bytes do; all
/// of the file for an index that is not read by its sections.
#[allow(clippy::type_complexity)]
fn end_of_index(key: &StorePath, end: &Bytes, size: u64) -> Result<Result<(Remote, Option<(Range<u64>, Range<u64>)>), u64>> {
    let n = end.len();
    let first = size - n as u64;
    ensure!(n >= 12 && end[n - 4..] == *b"PFA1", "not a Puffin file");
    let footer_len = u64::from(u32::from_le_bytes(end[n - 12..n - 8].try_into().expect("four bytes")));
    let footer_at = size.checked_sub(12 + footer_len).context("Puffin footer longer than the file")?;
    if footer_at < first {
        return Ok(Err(size - footer_at));
    }
    let within = |range: &Range<u64>| end.slice((range.start - first) as usize..(range.end - first) as usize);
    let footer: serde_json::Value = serde_json::from_slice(&within(&(footer_at..size - 12)))?;
    let blobs = footer["blobs"].as_array().context("Puffin file without blobs")?;
    let place = |blob: &serde_json::Value| -> Result<Range<u64>> {
        let offset = blob["offset"].as_u64().context("blob offset")?;
        let end = offset.checked_add(blob["length"].as_u64().context("blob length")?).filter(|end| *end <= footer_at).context("blob outside the file")?;
        Ok(offset..end)
    };
    let meta = blobs.first().context("Puffin file without a blob")?.clone();
    let blob = place(&meta)?;
    let kind = meta["type"].as_str().unwrap_or_default();
    if ![SEG3_BLOB_TYPE, SEG4_BLOB_TYPE].contains(&kind) || meta.get("compression-codec").is_some() {
        return Ok(Err(size));
    }
    ensure!(blob.end - blob.start >= TRAILER_LEN as u64, "index: too short");
    let trailer_at = blob.end - TRAILER_LEN as u64;
    if trailer_at < first {
        return Ok(Err(size - trailer_at));
    }
    let trailer = Trailer::parse(&within(&(trailer_at..blob.end)))?;
    let directory = trailer.directory_within(blob.end - blob.start)?;
    let directory = blob.start + directory.start..blob.start + directory.end;
    if directory.start < first {
        return Ok(Err(size - directory.start));
    }
    let table = blobs.iter().find(|blob| blob["type"] == KEYS_TABLE_BLOB_TYPE);
    let buckets = blobs.iter().find(|blob| blob["type"] == KEYS_BLOB_TYPE);
    let keys_of = table.map(|table| {
        let named = |name: &str| table["properties"][name].as_str().filter(|value| !value.is_empty()).map(str::to_string);
        (named("column"), named(index::ATTRIBUTES_PROPERTY).unwrap_or_default())
    });
    let keys = match (table, buckets) {
        (Some(table), Some(buckets)) => Some((place(table)?, place(buckets)?)),
        _ => None,
    };
    let remote = Remote { key: key.clone(), meta, blob_at: blob.start, trailer, directory: within(&directory), keys: None, keys_of };
    Ok(Ok((remote, keys)))
}

/// A source's index for a merge: all of it when it is `whole_bytes` or
/// fewer, and otherwise its end, from where its directory begins.
async fn open_index(store: &Store, index: &IndexFile, whole_bytes: u64) -> Result<IndexAt> {
    if index.size <= whole_bytes {
        return Ok(IndexAt::Whole(fetch(store, &index.path).await?));
    }
    let key = key_of(store, &index.path)?;
    let size = index.size;
    let get = |range: Range<u64>| {
        let key = &key;
        async move {
            // The store has no answer for no bytes.
            if range.start >= range.end {
                return Ok(Bytes::new());
            }
            let bytes = store.store.get_range(key, range.clone()).await.with_context(|| format!("fetch bytes {} to {} of {}", range.start, range.end, index.path))?;
            ensure!(bytes.len() as u64 == range.end - range.start, "{} gave {} bytes of the {} asked for", index.path, bytes.len(), range.end - range.start);
            Ok(bytes)
        }
    };
    let mut tail = if index.tail > 0 { index.tail } else { INDEX_END_READ }.clamp(12, size);
    loop {
        let end = get(size - tail..size).await?;
        if tail == size {
            return Ok(IndexAt::Whole(end));
        }
        match end_of_index(&key, &end, size).with_context(|| format!("read the end of {}", index.path))? {
            Ok((mut remote, keys)) => {
                if let Some((table, buckets)) = keys {
                    let first = size - tail;
                    let table = if table.start >= first { end.slice((table.start - first) as usize..(table.end - first) as usize) } else { get(table).await? };
                    remote.keys = Some((table, buckets));
                }
                return Ok(IndexAt::Store(remote));
            }
            Err(needed) => tail = needed.max(tail + 1).min(size),
        }
    }
}

/// Where a part of a source's rows is: at hand, or these bytes of an object.
enum PartFrom {
    AtHand(Bytes),
    InStore(StorePath, Range<u64>),
}

/// Row groups of one source that follow one another, taken together.
struct Part {
    source: usize,
    /// The first of its row groups.
    group: usize,
    from: PartFrom,
}

/// The bytes row group `group` of a file takes: from the first of its
/// column chunks' to the last.
pub(crate) fn span_of(footer: &ParquetMetaData, group: usize) -> Range<u64> {
    let (mut start, mut end) = (u64::MAX, 0);
    for column in footer.row_group(group).columns() {
        let (offset, length) = column.byte_range();
        start = start.min(offset);
        end = end.max(offset + length);
    }
    if start < end {
        start..end
    } else {
        0..0
    }
}

/// The sources' rows as the parts they are read in, in the order they are
/// written: a source at hand whole, and one in the store by its row groups,
/// as many together as make `part_bytes`.
fn parts_of(store: &Store, opened: &[Opened], part_bytes: u64) -> Result<Vec<Part>> {
    let mut parts = Vec::new();
    for (source, opened) in opened.iter().enumerate() {
        let groups = opened.footer.num_row_groups();
        if groups == 0 {
            continue;
        }
        if let Some(data) = &opened.data {
            parts.push(Part { source, group: 0, from: PartFrom::AtHand(data.clone()) });
            continue;
        }
        let key = key_of(store, &opened.file.path)?;
        let mut open: Option<(usize, Range<u64>)> = None;
        for group in 0..groups {
            let span = span_of(&opened.footer, group);
            open = Some(match open {
                None => (group, span),
                Some((first, held)) if held.end - held.start < part_bytes => {
                    let both = if held.is_empty() {
                        span
                    } else if span.is_empty() {
                        held
                    } else {
                        held.start.min(span.start)..held.end.max(span.end)
                    };
                    (first, both)
                }
                Some((first, held)) => {
                    parts.push(Part { source, group: first, from: PartFrom::InStore(key.clone(), held) });
                    (group, span)
                }
            });
        }
        if let Some((first, held)) = open {
            parts.push(Part { source, group: first, from: PartFrom::InStore(key, held) });
        }
    }
    Ok(parts)
}

/// A part being fetched, or the task that fetches them all, and not any
/// further once nobody waits for it.
struct Fetching<T = Result<Window>>(tokio::task::JoinHandle<T>);

impl<T> Drop for Fetching<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// A part on its way to whoever writes it.
enum Coming {
    Here(Window),
    Fetching(Fetching),
}

/// Send the parts on in their order as they come from the store, `fetches`
/// of them asked for at once, holding no more bytes that the taker has not
/// let go than `ahead_bytes` (or one part, if one is more).
async fn fetch_parts(store: Store, from: Vec<PartFrom>, ahead_bytes: u64, fetches: usize, to: mpsc::Sender<Result<Window>>) {
    // Room is counted in kibibytes.
    let all = u32::try_from((ahead_bytes >> 10).max(1)).unwrap_or(u32::MAX);
    let room = Arc::new(Semaphore::new(all as usize));
    let mut coming: VecDeque<Coming> = VecDeque::new();
    let mut from = from.into_iter().peekable();
    loop {
        while coming.len() < fetches.max(1) {
            let held = match from.peek() {
                None => break,
                Some(PartFrom::AtHand(_)) => None,
                Some(PartFrom::InStore(_, range)) => {
                    let wanted = u32::try_from(((range.end - range.start) >> 10) + 1).unwrap_or(u32::MAX).min(all);
                    // The part next in line waits for its room, which comes
                    // as the taker lets go of what it has written. One
                    // behind others takes room only if there is some now:
                    // room is given in the order of the parts, so none is
                    // held by a part that cannot be taken yet.
                    let held = if coming.is_empty() { room.clone().acquire_many_owned(wanted).await.ok() } else { room.clone().try_acquire_many_owned(wanted).ok() };
                    match held {
                        Some(held) => Some(held),
                        None => break,
                    }
                }
            };
            match (from.next(), held) {
                (Some(PartFrom::AtHand(bytes)), _) => coming.push_back(Coming::Here(Window::whole(bytes))),
                (Some(PartFrom::InStore(_, range)), held) if range.is_empty() => coming.push_back(Coming::Here(Window { base: range.start, bytes: Bytes::new(), _room: held })),
                (Some(PartFrom::InStore(key, range)), Some(held)) => {
                    let store = store.clone();
                    coming.push_back(Coming::Fetching(Fetching(tokio::spawn(async move {
                        let bytes = store.store.get_range(&key, range.clone()).await.with_context(|| format!("fetch bytes {} to {} of {key}", range.start, range.end))?;
                        ensure!(bytes.len() as u64 == range.end - range.start, "{key} gave {} bytes of the {} asked for", bytes.len(), range.end - range.start);
                        Ok(Window { base: range.start, bytes, _room: Some(held) })
                    }))));
                }
                _ => break,
            }
        }
        let part = match coming.pop_front() {
            None => break,
            Some(Coming::Here(window)) => Ok(window),
            Some(Coming::Fetching(mut task)) => (&mut task.0).await.unwrap_or_else(|err| Err(anyhow::anyhow!("a fetch stopped: {err}"))),
        };
        let failed = part.is_err();
        if to.send(part).await.is_err() || failed {
            break;
        }
    }
}

/// What a file's writer writes, handed on in parts of `part_bytes` as each
/// fills: as many parts as an upload may have ([`PARTS_MOST`]) and no
/// more. A part past those is not handed on, the writer is told so, and
/// `outgrown` is set ([`Outgrown`]): the store would refuse it, after all
/// the others had been sent.
struct PartSink {
    part: Vec<u8>,
    part_bytes: usize,
    to: mpsc::Sender<Bytes>,
    written: u64,
    handed: u64,
    outgrown: Arc<std::sync::atomic::AtomicBool>,
}

impl PartSink {
    fn new(part_bytes: usize, to: mpsc::Sender<Bytes>, outgrown: Arc<std::sync::atomic::AtomicBool>) -> PartSink {
        let part_bytes = part_bytes.max(1);
        PartSink { part: Vec::with_capacity(part_bytes), part_bytes, to, written: 0, handed: 0, outgrown }
    }

    fn send(&mut self, part: Vec<u8>) -> std::io::Result<()> {
        if self.handed == PARTS_MOST {
            self.outgrown.store(true, std::sync::atomic::Ordering::Relaxed);
            return Err(std::io::Error::other(format!("more than the {PARTS_MOST} parts an upload may have, of {} bytes each", self.part_bytes)));
        }
        self.handed += 1;
        self.to.blocking_send(Bytes::from(part)).map_err(|_| std::io::Error::new(std::io::ErrorKind::BrokenPipe, "the upload stopped"))
    }

    /// Hand on what is left.
    fn finish(&mut self) -> std::io::Result<()> {
        let rest = std::mem::take(&mut self.part);
        if rest.is_empty() {
            return Ok(());
        }
        self.send(rest)
    }
}

impl Write for PartSink {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        let mut rest = data;
        while !rest.is_empty() {
            let take = (self.part_bytes - self.part.len()).min(rest.len());
            self.part.extend_from_slice(&rest[..take]);
            rest = &rest[take..];
            if self.part.len() == self.part_bytes {
                let full = std::mem::replace(&mut self.part, Vec::with_capacity(self.part_bytes));
                self.send(full)?;
            }
        }
        self.written += data.len() as u64;
        Ok(data.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Send the parts of an object to the store as they come, `uploads` at
/// once. The object is not there until what this returns is finished.
///
/// A part is taken from where it waits only once there is room to send
/// it. Taken before, it was a part held here beside the one waiting, the
/// one being filled and those on their way: one more than a merge is
/// counted to hold ([`Streaming::held_bytes`]).
///
/// An upload that a part fails in is given up here, and one let go of
/// unended, as when the merge is, by a task of its own ([`Upload`]).
async fn put_parts(store: &Store, key: &StorePath, mut parts: mpsc::Receiver<Bytes>, part_bytes: usize, uploads: usize) -> Result<Upload> {
    let mut upload = Upload::begin(store, key, part_bytes).await?;
    loop {
        upload.room(uploads).await?;
        let Some(part) = parts.recv().await else { break };
        upload.put(part);
    }
    Ok(upload)
}

/// Merge `sources` without holding their rows, and store the merged file
/// and its index.
///
/// Of a source in the store only the footer is read first. Its row groups
/// are then read a part at a time, in the order they are written, each
/// part's column chunks copied as they are into a file that goes to the
/// store in parts as it is written. What the merge holds of rows is what
/// [`Streaming`] allows, whatever the size of the file it makes, until
/// that is more than 10,000 parts of 16 MiB hold: such a file goes in
/// larger parts, and the merge holds a few of those
/// ([`Streaming::sized`]).
///
/// The index is merged the same way. Of a source's index in the store its
/// end is read first, where its directory is; its four sections are then
/// each read forward a step at a time as the terms are walked, and the
/// merged index goes to the store in parts as it is written: its long
/// lists of rows as each term is added, its other three sections, put by
/// until then in files that have no name ([`Streaming::scratch`]) or held
/// where there is nowhere for them, after the last term. A small index is
/// fetched whole. Keys, which a table of spans has, are merged before the
/// terms and by parts too: see [`send_merged_index`].
///
/// Of what is timed, the fetch is the reading of footers and indexes, the
/// splice runs from then until the last row group is written (the reading
/// of the rows and the sending of most of them within it), and the store is
/// what was left to send after that.
async fn merge_streamed(store: &Store, sources: Vec<MergeSource>, shape: Shape, column_stats: bool, fetches: usize, how: &Streaming) -> Result<Merged> {
    merge_streamed_told(store, sources, shape, column_stats, fetches, how, Copying::told()).await
}

/// [`merge_streamed`] by a process that makes copies of short attributes
/// ([`Copying::Found`]) or was told to make none ([`Copying::None`]).
///
/// What it makes is sent in parts of the sizes its sources' stored bytes
/// ask for ([`Streaming::sized`]), so that neither the file nor the index
/// is more parts than an upload may have. Should either come to more all
/// the same ([`Outgrown`]), the merge is made again, once, in parts that
/// hold the largest object a store takes.
async fn merge_streamed_told(store: &Store, sources: Vec<MergeSource>, shape: Shape, column_stats: bool, fetches: usize, how: &Streaming, copying: Copying) -> Result<Merged> {
    let how = how.sized_for(sources.iter().map(|source| &source.file));
    match merge_streamed_in(store, sources.clone(), shape, column_stats, fetches, &how, copying).await {
        Err(err) => match err.downcast_ref::<Outgrown>().and_then(|outgrown| how.regrown(*outgrown)) {
            Some(larger) => {
                eprintln!("a merge is made again in larger parts: {err:#}");
                let indexes: Vec<u64> = sources.iter().filter_map(|source| source.file.index.as_ref().map(|index| index.size)).collect();
                let work = Work::here().holding(More::than(&how, &larger, &indexes));
                work.part(merge_streamed_in(store, sources, shape, column_stats, fetches, &larger, copying)).await
            }
            None => Err(err),
        },
        merged => merged,
    }
}

/// [`merge_streamed_told`], in the parts `how` has.
async fn merge_streamed_in(store: &Store, sources: Vec<MergeSource>, shape: Shape, column_stats: bool, fetches: usize, how: &Streaming, copying: Copying) -> Result<Merged> {
    // Rows written again may turn out to be due a copy of their short
    // attributes that the file has no column for ([`WantsCopy`]): the merge
    // is then made again, from its beginning, with the column.
    if crate::batch::own_attributes(shape).is_none() || copying != Copying::Found {
        return merge_streamed_as(store, sources, shape, column_stats, fetches, how, copying).await;
    }
    match merge_streamed_as(store, sources.clone(), shape, column_stats, fetches, how, Copying::Found).await {
        Err(err) if err.downcast_ref::<WantsCopy>().is_some() => merge_streamed_as(store, sources, shape, column_stats, fetches, how, Copying::Given).await,
        merged => merged,
    }
}

/// [`merge_streamed`], with what it does about the copy of the short
/// attributes in the file it writes (`copying`).
async fn merge_streamed_as(store: &Store, sources: Vec<MergeSource>, shape: Shape, column_stats: bool, fetches: usize, how: &Streaming, copying: Copying) -> Result<Merged> {
    let t = Instant::now();
    let work = Work::here();
    let fetches = fetches.max(1);
    // Futures that own what they use, behind one type: the caller's task
    // may have to be `Send`.
    let mut from_memory = 0;
    let mut opens: Vec<BoxFuture<'static, Result<Opened>>> = Vec::with_capacity(sources.len());
    for source in sources {
        let at_hand = source.at_hand();
        let MergeSource { file, kept } = source;
        // Bytes at hand are the file's and its index's as they were stored.
        if let (true, Some((data, index))) = (at_hand, kept) {
            from_memory += 1;
            opens.push(
                async move {
                    let footer = footer_of(&data, &file.path)?;
                    Ok(Opened { file, data: Some(data), footer, index: index.map(IndexAt::Whole) })
                }
                .boxed(),
            );
            continue;
        }
        let (store, whole_index_bytes) = (store.clone(), how.whole_index_bytes);
        opens.push(
            async move {
                let index = async {
                    match &file.index {
                        Some(index) => open_index(&store, index, whole_index_bytes).await.map(Some),
                        None => Ok(None),
                    }
                };
                let (footer, index) = tokio::try_join!(fetch_footer(&store, &file.path, file.size, FOOTER_READ), index)?;
                Ok(Opened { file, data: None, footer, index })
            }
            .boxed(),
        );
    }
    let opened: Vec<Opened> = stream::iter(opens).buffered(fetches).try_collect().await?;
    let fetch_ns = t.elapsed().as_nanos() as u64;
    let full = is_full_of(&opened.iter().map(|s| &s.footer).collect::<Vec<_>>(), how.together)?;

    let (rows, min_ts_ns, max_ts_ns, day, count) = (
        opened.iter().map(|s| s.file.rows).sum::<u64>(),
        opened.iter().map(|s| s.file.min_ts_ns).min().unwrap_or(0),
        opened.iter().map(|s| s.file.max_ts_ns).max().unwrap_or(0),
        opened.first().and_then(|s| s.file.day),
        opened.len(),
    );
    ensure!(count > 0, "nothing to merge");
    let in_footers = opened.iter().map(|s| s.footer.file_metadata().num_rows() as u64).sum::<u64>();
    if in_footers != rows {
        // Which of them, for whoever reads the log.
        let other: Vec<String> = opened
            .iter()
            .filter(|s| s.footer.file_metadata().num_rows() as u64 != s.file.rows)
            .take(4)
            .map(|s| format!("{} has {} rows{} and the table says {}", s.file.path, s.footer.file_metadata().num_rows(), if s.data.is_some() { " as it is held here" } else { "" }, s.file.rows))
            .collect();
        bail!("the sources' footers count {in_footers} rows and the table {rows}: of {} sources, {}", opened.len(), other.join("; "));
    }
    // Before a row is read or anything is sent: what the sources'
    // directories say one word's positions would come to in the index of
    // the file, which holds so much of one word and no more, and whether
    // they all say they hold the same columns. An index of every row, or
    // none: where a source has none no directory is read,
    // of whichever source, as no index is merged. Each source's index has
    // been opened by now, whole or by its end, and one that did not open
    // has failed the merge whatever the others have. On a thread of its
    // own, as whatever reads a directory through is.
    let stored = opened.iter().fold(0u64, |bytes, s| bytes.saturating_add(s.file.size));
    let (mut opened, within) = work.on_a_thread(move || {
        #[cfg(test)]
        crate::stops::here("the directories of a merge", &opened.iter().map(|s| s.file.path.as_str()).collect::<String>());
        let within = || -> Result<()> {
            if !opened.iter().all(|s| s.index.is_some()) {
                return Ok(());
            }
            let (mut directories, mut said) = (Vec::with_capacity(count), Vec::with_capacity(count));
            for (s, index) in opened.iter().filter_map(|s| s.index.as_ref().map(|index| (s, index))) {
                let named = index_of(&s.file);
                let (directory, fields) = index.said(&named, s.file.rows)?;
                directories.push(directory);
                said.push((named, fields));
            }
            said_by_all(&said)?;
            refuse_past(directories.iter(), POSITIONS_MOST, count, stored)
        };
        let within = within();
        (opened, within)
    })
    .await
    .context("the merge stopped")?;
    within?;
    // Late rows put together are late rows still, and are named so.
    let name = merged_name(crate::batch::merged_prefix(opened.iter().map(|s| s.file.path.as_str())), full);
    let (data_path, index_path) = (format!("data/{name}.parquet"), format!("index/{name}.puffin"));
    let (data_key, index_key) = (store.key(&data_path), store.key(&index_path));

    let (starts, from): (Vec<(usize, usize)>, Vec<PartFrom>) = parts_of(store, &opened, how.part_bytes)?.into_iter().map(|part| ((part.source, part.group), part.from)).unzip();
    // An index of every row, or none. What of the merged one is put by is
    // no more than the sources' indexes are.
    let index_bytes: u64 = opened.iter().filter_map(|s| s.file.index.as_ref().map(|index| index.size)).sum();
    let indexes: Option<Vec<(Arc<str>, IndexAt, u64)>> = opened.iter_mut().map(|s| s.index.take().map(|index| (index_of(&s.file), index, s.file.rows))).collect();
    let (footers, paths): (Vec<ParquetMetaData>, Vec<String>) = opened.into_iter().map(|s| (s.footer, s.file.path)).unzip();

    let t = Instant::now();
    // The index, on a thread of its own while the rows go by: read from its
    // sources as their terms are walked, and sent as it is written.
    let indexed = indexes.is_some();
    // Set when the rows are found due a copy the file has no column for
    // ([`WantsCopy`]): the merge is to be made again, and its index, which
    // is merged beside the rows, stops at what it writes next. Nothing
    // else sets it, and a merge that is not made again is not stopped.
    let stopped = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let index_stopped = stopped.clone();
    // Set when the file, or the index, comes to more parts than an upload
    // may have ([`Outgrown`]).
    let (outgrown, index_outgrown) = (Arc::new(std::sync::atomic::AtomicBool::new(false)), Arc::new(std::sync::atomic::AtomicBool::new(false)));
    let (of_file, of_index) = (outgrown.clone(), index_outgrown.clone());
    let (index_tx, index_rx) = mpsc::channel::<Bytes>(1);
    let (of_store, runtime, index_upload_bytes, step, scratch) = (store.clone(), tokio::runtime::Handle::current(), how.index_upload_bytes, how.index_step_bytes, how.scratch);
    let indexing = work.on_a_thread(move || -> Result<(Option<SentFile>, u64)> {
        let t = Instant::now();
        let sent = match indexes {
            Some(mut indexes) => {
                let heads = indexes.iter_mut().map(|(named, at, rows)| Head::of(named, at, *rows, &of_store, &runtime, step)).collect::<Result<Vec<_>>>()?;
                // Beside the server's log only where that leaves the log its
                // room: held until the index is sent.
                let (scratch, _given) = put_by_for(scratch, index_bytes);
                #[cfg(test)]
                crate::stops::here("the index of a merge", &heads[0].named);
                Some(send_merged_index(heads, shape, Box::new(Stopping { to: Ending(PartSink::new(index_upload_bytes, index_tx, of_index)), stopped: index_stopped }), scratch)?)
            }
            None => None,
        };
        Ok((sent, t.elapsed().as_nanos() as u64))
    });
    let index_upload = async {
        match indexed {
            true => Some(put_parts(store, &index_key, index_rx, how.index_upload_bytes, how.index_uploads).await),
            false => None,
        }
    };

    // The rows: read by one task, written by a thread, sent by this one.
    let (window_tx, mut window_rx) = mpsc::channel::<Result<Window>>(1);
    let fetching = Fetching(tokio::spawn(fetch_parts(store.clone(), from, how.ahead_bytes, fetches, window_tx)));
    let (part_tx, part_rx) = mpsc::channel::<Bytes>(1);
    let (upload_bytes, together) = (how.upload_bytes, how.together);
    #[cfg(test)]
    let named = paths.concat();
    let splicing = work.on_a_thread(move || -> Result<(ParquetMetaData, u64, u64)> {
        let (mut current, mut next): (Option<Arc<Window>>, usize) = (None, 0);
        let mut window_of = |source: usize, group: usize| -> Result<Arc<Window>> {
            if starts.get(next) == Some(&(source, group)) {
                #[cfg(test)]
                crate::stops::here("a part of a merge", &named);
                goes_on()?;
                // The part before is let go first: what is read ahead is
                // counted by what is held.
                current = None;
                let window = window_rx.blocking_recv().context("the sources' rows stopped coming")??;
                current = Some(Arc::new(window));
                next += 1;
            }
            current.clone().context("a row group with no part of its file at hand")
        };
        let mut sink = PartSink::new(upload_bytes, part_tx, of_file.clone());
        let footers: Vec<&ParquetMetaData> = footers.iter().collect();
        let paths: Vec<&str> = paths.iter().map(String::as_str).collect();
        let spliced = splice_into(&mut sink, &footers, &paths, shape, together, copying, &mut window_of).and_then(|spliced| Ok((spliced, sink.finish()?)));
        // The index of a merge that is to be made again is thrown away.
        if matches!(&spliced, Err(err) if err.downcast_ref::<WantsCopy>().is_some()) || of_file.load(std::sync::atomic::Ordering::Relaxed) {
            stopped.store(true, std::sync::atomic::Ordering::Relaxed);
        }
        let ((metadata, again_rows), ()) = spliced?;
        Ok((metadata, sink.written, again_rows))
    });
    let spliced = async {
        let spliced = splicing.await;
        (spliced, t.elapsed().as_nanos() as u64)
    };
    let (uploaded, (spliced, splice_ns), indexing, index_uploaded) = tokio::join!(put_parts(store, &data_key, part_rx, how.upload_bytes, how.uploads), spliced, indexing, index_upload);
    drop(fetching);
    let t = Instant::now();

    // The file and its index are in the store only when all of both is
    // what it should be.
    fn kept<T>(result: Result<T>, failed: &mut Option<anyhow::Error>) -> Option<T> {
        match result {
            Ok(value) => Some(value),
            Err(err) => {
                failed.get_or_insert(err);
                None
            }
        }
    }
    let mut failed = None;
    // A merge that is to be made again says so, whatever else stopped with
    // it.
    let wants_copy = matches!(&spliced, Ok(Err(err)) if err.downcast_ref::<WantsCopy>().is_some());
    let upload = kept(uploaded.with_context(|| format!("store {data_path}")), &mut failed);
    let index_upload = kept(index_uploaded.transpose().with_context(|| format!("store {index_path}")), &mut failed);
    let spliced = spliced.context("the merge stopped").and_then(|spliced| spliced).and_then(|(metadata, size, again_rows)| {
        ensure!(metadata.file_metadata().num_rows() as u64 == rows, "the merged file holds {} rows and its sources {rows}", metadata.file_metadata().num_rows());
        Ok((metadata, size, again_rows))
    });
    let spliced = kept(spliced, &mut failed);
    let sent = kept(indexing.context("the merge stopped").and_then(|sent| sent), &mut failed);
    if let Some(err) = failed {
        // What was begun in the store is given up, the file and its index
        // together: the merge has failed, and is told so after one wait.
        Upload::abort_both(upload, index_upload.flatten()).await;
        let outgrown = Outgrown { data: outgrown.load(std::sync::atomic::Ordering::Relaxed), index: index_outgrown.load(std::sync::atomic::Ordering::Relaxed) };
        return Err(match (wants_copy, outgrown.data || outgrown.index) {
            (true, _) => WantsCopy.into(),
            (false, true) => err.context(outgrown),
            (false, false) => err,
        });
    }
    let (Some(upload), Some(index_upload), Some((metadata, size, again_rows)), Some((sent, index_ns))) = (upload, index_upload, spliced, sent) else { bail!("the merge stopped") };
    let (index_wait_ns, index_pour_ns) = sent.as_ref().map_or((0, 0), |sent| (sent.wait_ns, sent.pour_ns));
    let (index, index_bytes, terms) = match (index_upload, sent) {
        // The index first: a data file in the store is one whose index is.
        (Some(index_upload), Some(sent)) => {
            if let Err(err) = index_upload.finish().await {
                upload.abort().await;
                return Err(err).with_context(|| format!("store {index_path}"));
            }
            (Some(IndexFile { path: store.url_for(&index_path), size: sent.size, tail: sent.tail }), sent.size, sent.terms)
        }
        (Some(index_upload), None) => {
            Upload::abort_both(Some(index_upload), Some(upload)).await;
            bail!("the merge made no index of {index_path}");
        }
        (None, _) => (None, 0, 0),
    };
    upload.finish().await.with_context(|| format!("store {data_path}"))?;

    let stats = column_stats.then(|| ColumnStats::from_footer(&metadata));
    let file = DataFile { path: store.url_for(&data_path), size, rows, min_ts_ns, max_ts_ns, sorted: false, day, stats, index, index_blob: None };
    Ok(Merged { file, sources: count, from_memory, index_bytes, terms, fetch_ns, splice_ns, again_rows, index_ns, index_wait_ns, index_pour_ns, store_ns: t.elapsed().as_nanos() as u64 })
}

/// Merge sources whose bytes are all at hand, in memory, and store the
/// merged file and its index.
async fn merge_at_hand(store: &Store, sources: Vec<MergeSource>, shape: Shape, column_stats: bool, together: Together) -> Result<Merged> {
    let fetched: Vec<Source> = sources.into_iter().filter_map(|MergeSource { file, kept }| kept.map(|(data, index)| Source { file, data, index })).collect();
    let (from_memory, fetch_ns) = (fetched.len(), 0);

    let (rows, min_ts_ns, max_ts_ns, day, count) = (
        fetched.iter().map(|s| s.file.rows).sum::<u64>(),
        fetched.iter().map(|s| s.file.min_ts_ns).min().unwrap_or(0),
        fetched.iter().map(|s| s.file.max_ts_ns).max().unwrap_or(0),
        fetched.first().and_then(|s| s.file.day),
        fetched.len(),
    );
    // Late rows put together are late rows still, and are named so.
    let prefix = crate::batch::merged_prefix(fetched.iter().map(|s| s.file.path.as_str()));
    let built = Work::here().on_a_thread(move || {
        #[cfg(test)]
        crate::stops::here("a merge at hand", &fetched.iter().map(|s| s.file.path.as_str()).collect::<String>());
        build_as(&fetched, shape, together)
    });
    let built = built.await.context("the merge stopped")??;
    ensure!(built.metadata.file_metadata().num_rows() as u64 == rows, "the merged file holds {} rows and its sources {rows}", built.metadata.file_metadata().num_rows());

    let t = Instant::now();
    let name = merged_name(prefix, built.full);
    let (data_path, index_path) = (format!("data/{name}.parquet"), format!("index/{name}.puffin"));
    let size = built.data.len() as u64;
    let stats = column_stats.then(|| ColumnStats::from_footer(&built.metadata));
    let (data_key, index_key) = (store.key(&data_path), store.key(&index_path));
    let put_data = put_multipart(store, &data_key, built.data, 16 << 20, 8);
    let (index, index_bytes, terms) = match built.index {
        Some((file, terms)) => {
            let (index_bytes, tail) = (file.len() as u64, crate::index::index_tail(&file));
            let put_index = put_multipart(store, &index_key, Bytes::from(file), 16 << 20, 8);
            let (data, index) = tokio::join!(put_data, put_index);
            data.with_context(|| format!("store {data_path}"))?;
            index.with_context(|| format!("store {index_path}"))?;
            (Some(IndexFile { path: store.url_for(&index_path), size: index_bytes, tail }), index_bytes, terms)
        }
        None => {
            put_data.await.with_context(|| format!("store {data_path}"))?;
            (None, 0, 0)
        }
    };
    let file = DataFile { path: store.url_for(&data_path), size, rows, min_ts_ns, max_ts_ns, sorted: false, day, stats, index, index_blob: None };
    Ok(Merged { file, sources: count, from_memory, index_bytes, terms, fetch_ns, splice_ns: built.splice_ns, again_rows: built.again_rows, index_ns: built.index_ns, index_wait_ns: 0, index_pour_ns: 0, store_ns: t.elapsed().as_nanos() as u64 })
}

/// [`build_as`] with every row group copied as it is.
#[cfg(test)]
fn build(sources: &[Source], shape: Shape) -> Result<Built> {
    build_as(sources, shape, Together::NONE)
}

/// Merge `sources`, which are in the order their rows are to have.
fn build_as(sources: &[Source], shape: Shape, together: Together) -> Result<Built> {
    // An index of every row, or none: where a source has none no index is
    // read, of whichever source. What each source's says of itself is
    // read first, and a merge whose index would hold more of one word's
    // positions than an index holds, or whose sources' indexes do not say
    // that they hold the same columns, is refused before its rows are put
    // together, as one of sources in the store is before it reads a row.
    let heads = match sources.iter().all(|s| s.index.is_some()) {
        true => Some(sources.iter().filter_map(|s| s.index.as_deref().map(|index| Head::of_file(&index_of(&s.file), index, s.file.rows))).collect::<Result<Vec<_>>>()?),
        false => None,
    };
    if let Some(heads) = &heads {
        shared_fields(heads)?;
        let stored = sources.iter().fold(0u64, |bytes, s| bytes.saturating_add(s.file.size));
        refuse_past(heads.iter().map(|head| &head.directory), POSITIONS_MOST, sources.len(), stored)?;
    }
    let t = Instant::now();
    let (data, metadata, again_rows, full) = splice(sources, shape, together)?;
    let splice_ns = t.elapsed().as_nanos() as u64;
    let t = Instant::now();
    let index = match &heads {
        Some(heads) => Some(merged_index(heads, shape)?),
        None => None,
    };
    Ok(Built { data, metadata, index, splice_ns, index_ns: t.elapsed().as_nanos() as u64, again_rows, full })
}

/// The index file of a merged file: its sources' index files, each read as
/// far as what it says of itself, merged in that order. Returns the file
/// and the number of terms it holds.
fn merged_index(heads: &[Head<'_>], shape: Shape) -> Result<(Vec<u8>, u64)> {
    let (blob, terms) = merge_heads(heads, CARRIED_POSITIONS_BYTES)?;
    // With positions when its sources had them.
    let positions = Trailer::parse(&blob)?.version >= 4;
    let named = Named::of(heads, shape)?;
    let built = named.merged_keys(heads, crate::keys::Held::default())?.map(MergedKeys::built).transpose()?;
    let properties = named.properties(positions, terms, crc32fast::hash(&blob));
    Ok((index::puffin_index_file(Named::blob_type(positions), named.text_field_id(), &blob, &properties, built.as_ref().and_then(|built| named.keyed(built)))?, terms))
}

/// Where a merge puts a file's keys by between walking its sources' and
/// writing the buckets: a file that has no name, where merges have a
/// directory for such, and memory where they have none.
enum KeysTape {
    Held(crate::keys::Held),
    Writing(std::io::BufWriter<index::ScratchFile>),
    Reading(std::io::BufReader<index::ScratchFile>),
    /// Between the two, and after a failure.
    Lost,
}

impl KeysTape {
    fn in_dir(dir: Option<&std::path::Path>) -> Result<KeysTape> {
        Ok(match dir {
            Some(dir) => KeysTape::Writing(std::io::BufWriter::with_capacity(1 << 20, index::scratch_file(dir)?)),
            None => KeysTape::Held(crate::keys::Held::default()),
        })
    }
}

impl Tape for KeysTape {
    fn put(&mut self, bytes: &[u8]) -> Result<()> {
        match self {
            KeysTape::Held(held) => held.put(bytes),
            KeysTape::Writing(file) => file.write_all(bytes).context("put a file's keys by"),
            KeysTape::Reading(_) | KeysTape::Lost => bail!("keys put by after they were read"),
        }
    }

    fn rewind(&mut self) -> Result<()> {
        use std::io::Seek;
        match std::mem::replace(self, KeysTape::Lost) {
            KeysTape::Held(mut held) => {
                held.rewind()?;
                *self = KeysTape::Held(held);
            }
            KeysTape::Writing(file) => {
                let mut file = file.into_inner().map_err(|err| err.into_error()).context("put a file's keys by")?;
                file.seek(std::io::SeekFrom::Start(0)).context("read back a file's keys")?;
                *self = KeysTape::Reading(std::io::BufReader::with_capacity(1 << 20, file));
            }
            KeysTape::Reading(mut file) => {
                file.seek(std::io::SeekFrom::Start(0)).context("read back a file's keys")?;
                *self = KeysTape::Reading(file);
            }
            KeysTape::Lost => bail!("the keys put by are lost"),
        }
        Ok(())
    }

    fn take(&mut self, into: &mut [u8]) -> Result<usize> {
        use std::io::Read;
        match self {
            KeysTape::Held(held) => held.take(into),
            KeysTape::Reading(file) => file.read(into).context("read back a file's keys"),
            KeysTape::Writing(_) | KeysTape::Lost => bail!("keys read back before they were all put by"),
        }
    }
}

/// An index file that went to the store as it was made: its length, the
/// bytes at its end from its directory on, and the terms it holds.
struct SentFile {
    size: u64,
    tail: u64,
    terms: u64,
    /// What the walk waited for its sources to come from the store.
    wait_ns: u64,
    /// What it took after the last term: the sections put by, the
    /// directory and the file's end.
    pour_ns: u64,
}

/// Directories of so many bytes, a merge's sources' together, are long ones
/// ([`send_merged_index`]): those of ten million rows of ordinary words are
/// a few of them.
const GIVE_BACK_BYTES: usize = 64 << 20;

/// [`merged_index`] of sources that need not be at hand, written to `out`
/// as it is made: the same file, byte for byte, of which the merge holds
/// what it is reading and what it is sending. `out` is flushed once, when
/// the file is whole. The sources' directories are let go once their terms
/// are walked: in them, and in the merged one written after, stands the
/// first term of every block, which is a gigabyte of ten million rows that
/// are each one word of a thousand letters.
///
/// The file's keys, if its sources have keys, are merged first, since their
/// buckets lie before the index in the file. They are not held either: the
/// sources' buckets are read as they are walked, what the walk makes of
/// them is put by in `scratch`, and the buckets are sent from there
/// ([`crate::keys::merge_by_parts`]).
fn send_merged_index(sources: Vec<Head<'_>>, shape: Shape, mut out: Box<dyn Write + Send>, scratch: Option<&std::path::Path>) -> Result<SentFile> {
    let heads = sources.as_slice();
    let named = Named::of(heads, shape)?;
    let positions = with_positions(heads)?;
    out.write_all(b"PFA1").context("send an index")?;
    let mut at = 4u64;
    // The buckets' entry in the footer, and for the table's the table,
    // the field and what the footer says of both.
    let keyed = match named.merged_keys(heads, KeysTape::in_dir(scratch)?)? {
        Some(merged) => {
            let (field_id, of_keys) = named.keys_blob(merged.keys, merged.listed).context("keys of nothing a file names")?;
            let (len, table) = (merged.len, merged.table.clone());
            let blob = index::puffin_blob_entry(KEYS_BLOB_TYPE, field_id, at, len, of_keys.clone());
            merged.write(&mut out).context("send an index's keys")?;
            at += len;
            Some((blob, table, field_id, of_keys))
        }
        None => None,
    };
    let blob_at = at;
    let mut builder = Seg3Builder::sending(total_rows(heads)?, positions, out, scratch)?;
    #[cfg(test)]
    crate::stops::here("the terms of a merge", &heads[0].named);
    merge_terms(heads, &mut builder, CARRIED_POSITIONS_BYTES)?;
    let wait_ns: u64 = heads.iter().map(|head| if let HeadFrom::Store(of) = &head.from { of.waited.load(std::sync::atomic::Ordering::Relaxed) } else { 0 }).sum();
    // What long directories were held in goes back to the system at once:
    // the allocator keeps it until a thread gives it occasion, and the next
    // merge or fold is begun before that.
    let long = heads.iter().map(|head| head.directory.resident_bytes()).sum::<usize>() >= GIVE_BACK_BYTES;
    let give_back = || {
        if long {
            crate::heap::collect(crate::heap::Give::All);
        }
    };
    drop(sources);
    give_back();
    let pouring = Instant::now();
    let sent = builder.finish_sent()?;
    let mut out = sent.out;
    at += sent.len;
    let properties = named.properties(positions, sent.terms, sent.crc);
    let mut blobs = vec![index::puffin_blob_entry(Named::blob_type(positions), named.text_field_id(), blob_at, sent.len, index::puffin_properties(&properties))];
    if let Some((buckets_blob, table, field_id, of_keys)) = keyed {
        blobs.push(buckets_blob);
        blobs.push(index::puffin_blob_entry(KEYS_TABLE_BLOB_TYPE, field_id, at, table.len() as u64, of_keys));
        out.write_all(&table).context("send an index's keys")?;
        at += table.len() as u64;
    }
    let footer = index::puffin_footer(blobs);
    out.write_all(&footer).context("send an index")?;
    at += footer.len() as u64;
    out.flush().context("send an index")?;
    give_back();
    Ok(SentFile { size: at, tail: at - (blob_at + sent.dir_offset), terms: sent.terms, wait_ns, pour_ns: pouring.elapsed().as_nanos() as u64 })
}

/// What the file of a merged index says of it besides the index: its rows,
/// the columns whose values are among its terms, and its keys.
struct Named {
    shape: Shape,
    rows: u64,
    fields: Option<String>,
    /// Whether every source says its words are of any script.
    any_script: bool,
    /// What the file's keys are of, their column and their maps, when
    /// every source has keys of something they share.
    keys: Option<(Option<String>, String)>,
}

impl Named {
    fn of(heads: &[Head<'_>], shape: Shape) -> Result<Named> {
        let rows: u64 = heads.iter().map(|head| head.rows).sum();
        // The rows of each key, when every source lists them. The keys
        // are of what every source's are of: a column's values are among
        // them when every source's hold that column's, and the
        // attributes of maps when every source's hold the same maps'.
        let mut named: Option<(Option<String>, String)> = None;
        for head in heads {
            let Some((column, attributes)) = head.keys_of.clone() else {
                named = None;
                break;
            };
            named = Some(match named {
                None => (column, attributes),
                Some((seen, maps)) => (seen.filter(|seen| column.as_ref() == Some(seen)), if maps == attributes { maps } else { String::new() }),
            });
        }
        let named = named.filter(|(column, attributes)| column.is_some() || !attributes.is_empty());
        Ok(Named { shape, rows, fields: shared_fields(heads)?, any_script: all_any_script(heads), keys: named })
    }

    /// The keys of the file, its sources' walked together and put by on
    /// `tape`: none when the file is to have none, or its sources' cannot
    /// be put together.
    fn merged_keys<T: Tape>(&self, heads: &[Head<'_>], tape: T) -> Result<Option<MergedKeys<T>>> {
        if self.keys.is_none() {
            return Ok(None);
        }
        let sources = heads
            .iter()
            .map(|head| {
                let Some((table, buckets)) = &head.keys else { return Ok(None) };
                let read: crate::keys::ReadBuckets<'_> = match (buckets, &head.from) {
                    (KeysAt::Lent(buckets), _) => crate::keys::lent(buckets),
                    (KeysAt::InStore(place), HeadFrom::Store(of)) => {
                        let mut forward = Forward::new(place.clone(), of.step);
                        forward.begin(of);
                        let start = place.start;
                        Box::new(move |range: Range<u64>, into: &mut Vec<u8>| {
                            let bytes = forward.read(of, start + range.start..start + range.end)?;
                            into.clear();
                            into.extend_from_slice(&bytes);
                            Ok(())
                        })
                    }
                    (KeysAt::InStore(_), HeadFrom::Whole(_)) => bail!("keys in the store of an index that is at hand"),
                };
                Ok(Some(KeysOf { named: &head.named, table: &**table, read, rows: head.rows }))
            })
            .collect::<Result<Vec<_>>>()?;
        crate::keys::merge_by_parts(sources, tape)
    }

    fn blob_type(positions: bool) -> &'static str {
        if positions {
            SEG4_BLOB_TYPE
        } else {
            SEG3_BLOB_TYPE
        }
    }

    fn text_field_id(&self) -> i32 {
        self.shape.text_column().1
    }

    /// What the file says of an index of `terms` terms with this checksum.
    fn properties(&self, positions: bool, terms: u64, crc: u32) -> Vec<(&'static str, String)> {
        let (format, tokenizer) = (if positions { "seg4" } else { "seg3" }, index::tokenizer_name(positions, self.any_script));
        let mut properties = vec![
            ("column", self.shape.text_column().0.to_string()),
            ("tokenizer", tokenizer.to_string()),
            ("format", format.to_string()),
            ("rows", self.rows.to_string()),
            ("terms", terms.to_string()),
            ("crc32", format!("{crc:08x}")),
        ];
        // The values of a column are terms of the merged index when they
        // are terms of every source: only then is each row under one.
        if let Some(fields) = &self.fields {
            properties.push((index::FIELDS_PROPERTY, fields.clone()));
        }
        properties
    }

    /// The field the keys' blobs are of.
    fn keys_field_id(&self, column: &Option<String>, attributes: &str) -> i32 {
        // The first of the maps the sources' keys name, as a worker's file says it.
        self.shape
            .key_column()
            .filter(|_| column.is_some())
            .map(|(_, field_id)| field_id)
            .or(attributes.split(',').next().and_then(|first| index::attribute_columns_of(self.shape, true).iter().find(|(map, _)| *map == first)).map(|(_, field_id)| *field_id))
            .unwrap_or(self.text_field_id())
    }

    fn keyed<'a>(&'a self, built: &'a BuiltKeys) -> Option<index::Keyed<'a>> {
        self.keys.as_ref().map(|(column, attributes)| index::Keyed { column: column.as_deref(), attributes, field_id: self.keys_field_id(column, attributes), built })
    }

    /// The field of the two blobs of this many keys listing this many
    /// rows, and what the file's footer says of them.
    fn keys_blob(&self, keys: u64, listed: u64) -> Option<(i32, serde_json::Map<String, serde_json::Value>)> {
        self.keys.as_ref().map(|(column, attributes)| (self.keys_field_id(column, attributes), index::keys_properties(column.as_deref(), attributes, keys, listed)))
    }
}

/// Whether every one of the indexes says its words are of letters and
/// digits of any script. A table's files all say the same of their words:
/// whoever writes rows of a table writes them as it was made.
fn all_any_script(heads: &[Head<'_>]) -> bool {
    heads.iter().all(|head| matches!(head.meta["properties"]["tokenizer"].as_str(), Some(index::ANY_SCRIPT_TOKENIZER | index::ANY_SCRIPT_WORDS_TOKENIZER)))
}

/// The columns whose values are terms of an index, as its file says at its
/// end, in words no checksum is of.
fn fields_of(meta: &serde_json::Value) -> Option<String> {
    meta["properties"][index::FIELDS_PROPERTY].as_str().filter(|fields| !fields.is_empty()).map(str::to_string)
}

/// The columns whose values are terms of every one of the indexes.
fn shared_fields(heads: &[Head<'_>]) -> Result<Option<String>> {
    said_by_all(&heads.iter().map(|head| (head.named.clone(), fields_of(&head.meta))).collect::<Vec<_>>())
}

/// What all of `said`, each index with the columns it says it holds the
/// values of, say. A table is made to hold the values of certain columns,
/// and whoever writes to it is refused if its files would hold others, so
/// where one says otherwise it is damaged. Merged all the same, the file
/// would hold no column for whoever asks: a question that goes by one is
/// refused then over the whole table, and for good. The words name the
/// one that the fewest agree with.
fn said_by_all(said: &[(Arc<str>, Option<String>)]) -> Result<Option<String>> {
    let Some((first, fields)) = said.first() else { return Ok(None) };
    let Some((other, others)) = said.iter().find(|(_, others)| others != fields) else { return Ok(fields.clone()) };
    let alike = |one: &Option<String>| said.iter().filter(|(_, fields)| fields == one).count();
    let (odd, holds, rest, hold) = if alike(others) <= alike(fields) { (other, others, first, fields) } else { (first, fields, other, others) };
    let listed = |fields: &Option<String>| fields.clone().unwrap_or_default();
    bail!(
        "the index {odd} says that it holds the values of [{}], and {rest} those of [{}]: the indexes of a table all hold the same, so what one of them says is damaged. They are not merged: an index of both would hold no column's",
        listed(holds),
        listed(hold)
    )
}

/// One Parquet file holding the row groups of every source, in order, their
/// column chunks copied as they are but for the small ones `together`
/// names. Returns the file, its footer, the rows written again, and whether
/// the file is full of small row groups ([`is_full_of`]).
fn splice(sources: &[Source], shape: Shape, together: Together) -> Result<(Bytes, ParquetMetaData, u64, bool)> {
    let footers: Vec<ParquetMetaData> = sources.iter().map(|s| footer_of(&s.data, &s.file.path)).collect::<Result<_>>()?;
    let whole: Vec<Arc<Window>> = sources.iter().map(|s| Arc::new(Window::whole(s.data.clone()))).collect();
    let paths: Vec<&str> = sources.iter().map(|s| s.file.path.as_str()).collect();
    let footers_of: Vec<&ParquetMetaData> = footers.iter().collect();
    let full = is_full_of(&footers_of, together)?;
    let spliced = |copying: Copying| -> Result<(Vec<u8>, u64)> {
        let mut out = Vec::with_capacity(sources.iter().map(|s| s.data.len()).sum());
        let (_, again_rows) = splice_into(&mut out, &footers_of, &paths, shape, together, copying, &mut |source, _| Ok(whole[source].clone()))?;
        Ok((out, again_rows))
    };
    // Made again with a column for the copy of the short attributes when
    // rows written again turn out to be due one that no source has.
    let (out, again_rows) = match spliced(Copying::told()) {
        Err(err) if err.downcast_ref::<WantsCopy>().is_some() => spliced(Copying::Given)?,
        spliced => spliced?,
    };
    let out = Bytes::from(out);
    let metadata = ParquetMetaDataReader::new().with_page_index_policy(PageIndexPolicy::Optional).parse_and_finish(&out).context("read the merged file's footer")?;
    Ok((out, metadata, again_rows, full))
}

/// The columns of a file made of sources that do not all have the same:
/// a file leaves out the maps of typed values none of its rows has
/// ([`crate::batch::typed_fields`]), and the file made of several has each
/// that one of them has.
struct Joined {
    /// The file's columns as Parquet has them, and as Arrow does.
    root: parquet::schema::types::TypePtr,
    arrow: arrow::datatypes::SchemaRef,
    /// For each source, where each column of the file is among its own:
    /// nowhere, for a map none of its rows has.
    places: Vec<Vec<Option<usize>>>,
}

impl Joined {
    /// None where every source has the same columns, as mostly they do,
    /// and the file is to have no other. `with_copy` gives it a column for
    /// the copy of the record's own short attributes where no source has
    /// one: the map's, under the copy's name and ids, as a writer makes it.
    fn of(footers: &[&ParquetMetaData], paths: &[&str], shape: Shape, with_copy: bool) -> Result<Option<Joined>> {
        let first = footers[0].file_metadata();
        let copy = crate::batch::own_attributes(shape).map(crate::batch::short_name);
        let has = |footer: &&ParquetMetaData| footer.file_metadata().schema().get_fields().iter().any(|column| Some(column.name()) == copy.as_deref());
        let made = with_copy && copy.is_some() && !footers.iter().any(has);
        if !made && footers.iter().all(|footer| footer.file_metadata().schema() == first.schema()) {
            return Ok(None);
        }
        let own: Vec<arrow::datatypes::Schema> = footers
            .iter()
            .zip(paths)
            .map(|(footer, path)| parquet::arrow::parquet_to_arrow_schema(footer.file_metadata().schema_descr(), footer.file_metadata().key_value_metadata()).with_context(|| format!("read the columns of {path}")))
            .collect::<Result<_>>()?;
        let (mut fields, mut arrow_fields) = (Vec::new(), Vec::new());
        let mut found = vec![0usize; footers.len()];
        // The table's columns, and after them the copy of the record's own
        // attributes without the long ones, which a file may have made
        // ([`crate::batch::short_copy`]).
        let table = shape.schema();
        for name in table.fields().iter().map(|field| field.name().as_str()).chain(copy.as_deref()) {
            // The column as the first source that has it has it: the others
            // that have it have the same, and all have it but for a map
            // of typed values or the copy.
            let mut held: Option<(usize, &parquet::schema::types::TypePtr)> = None;
            for (s, footer) in footers.iter().enumerate() {
                let Some(column) = footer.file_metadata().schema().get_fields().iter().find(|column| column.name() == name) else {
                    ensure!(crate::batch::typed_base(name).is_some() || crate::batch::short_base(name).is_some(), "{} is without its {name} column", paths[s]);
                    continue;
                };
                found[s] += 1;
                match held {
                    None => held = Some((s, column)),
                    Some((with, of)) => ensure!(of == column, "{} has another {name} column than {}", paths[s], paths[with]),
                }
            }
            if let Some((s, column)) = held {
                fields.push(column.clone());
                arrow_fields.push(Arc::new(own[s].field_with_name(name).with_context(|| format!("the {name} column of {}", paths[s]))?.clone()));
            } else if let Some(map) = crate::batch::short_base(name).filter(|_| made) {
                // A map that is not of plain strings has no copy, and the
                // file no column for one.
                if let Some(field) = crate::batch::short_field(own[0].field_with_name(map).with_context(|| format!("the {map} column of {}", paths[0]))?) {
                    let alone = parquet::arrow::ArrowSchemaConverter::new().convert(&arrow::datatypes::Schema::new(vec![field.clone()]))?;
                    fields.push(alone.root_schema().get_fields().first().context("a copy with no column")?.clone());
                    arrow_fields.push(Arc::new(field));
                }
            }
        }
        for (s, footer) in footers.iter().enumerate() {
            ensure!(found[s] == footer.file_metadata().schema().get_fields().len(), "{} has a column the table has not", paths[s]);
        }
        let root = Arc::new(parquet::schema::types::Type::group_type_builder(first.schema().name()).with_fields(fields).build()?);
        let columns = parquet::schema::types::SchemaDescriptor::new(root.clone());
        let places: Vec<Vec<Option<usize>>> = footers
            .iter()
            .map(|footer| columns.columns().iter().map(|column| footer.file_metadata().schema_descr().columns().iter().position(|own| own.path() == column.path())).collect())
            .collect();
        // What says how the rows of a row group lie names columns by where
        // they are, which is the same in the file: the maps left out are
        // the last of the table's columns.
        for (s, footer) in footers.iter().enumerate() {
            for sorted in footer.row_groups().iter().filter_map(|group| group.sorting_columns()).flatten() {
                ensure!(places[s].get(sorted.column_idx as usize) == Some(&Some(sorted.column_idx as usize)), "{} is sorted by a column that is elsewhere in the merged file", paths[s]);
            }
        }
        let arrow = Arc::new(arrow::datatypes::Schema::new_with_metadata(arrow_fields, own[0].metadata().clone()));
        Ok(Some(Joined { root, arrow, places }))
    }
}

/// What the footer of a file made of row groups of several says of its
/// copy of the record's own attributes without the long ones
/// ([`crate::batch::ShortCopy`]): of a row group copied, what its source
/// said of it. A row group written again is read whole, the long values
/// with the rest, so its copy is made again of what was read, whichever
/// source its rows are of: rows of a file that had no copy have one from
/// then on, where the file being written has the copy's column and the
/// rows of the row group, all together, are to have one
/// ([`crate::batch::Held::pays`]).
struct Copies {
    own: Option<&'static str>,
    /// Where the copy's leaf columns are among the leaf columns of the
    /// file being written: nowhere in a file without the copy.
    leaves: Vec<usize>,
    /// What each source says of its copy.
    sources: Vec<Option<crate::batch::ShortCopy>>,
    /// The keys under which a value is long in any source, as they come.
    long_keys: Vec<String>,
    /// For each row group written so far.
    row_groups: Vec<Option<Vec<u32>>>,
    /// For the row group being put together of several.
    open: Option<Again>,
    /// Whether a row group written again whose rows are to have a copy
    /// stops the merge ([`WantsCopy`]): in a file without the copy's
    /// column, written by a process that makes copies, the first time.
    wants: bool,
    /// Whether a copy is made of the rows written again: not by a process
    /// told to make none ([`Copying::None`]), whose row groups written
    /// again have none in a file with the copy's column either.
    made: bool,
}

/// What a merge does about the copy of the short attributes
/// ([`crate::batch::ShortCopy`]) in the file it writes. Whatever it does,
/// a row group it copies as it is keeps what its file had and said.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Copying {
    /// As a process told to make no copies does
    /// (`SIGLAKE_SHORT_ATTRIBUTES=off`): the file has the copy's column
    /// where a source has it and no other way, a row group written again
    /// has no entry in it and is said to have no copy, and no rows stop
    /// the merge for one.
    None,
    /// The file has the column where a source has it and where the
    /// sources' footers tell that rows written again are due a copy
    /// ([`copy_told`]). Rows found due one in a file without the column
    /// stop the merge ([`WantsCopy`]).
    Found,
    /// The file has the column whatever its sources have: the second try
    /// of a merge the first stopped.
    Given,
}

impl Copying {
    /// What the merges of this process begin with.
    fn told() -> Copying {
        match crate::batch::short_copies_made() {
            true => Copying::Found,
            false => Copying::None,
        }
    }
}

/// What a merge stops with when rows it has written again are to have a
/// copy of their short attributes ([`crate::batch::Held::pays`]) and the
/// file it is writing has no column for one, no source having one: files
/// of a writer that made none, put together. Which rows are due one is
/// known when they have been read, and a file's columns before its first
/// row group is written, so the merge is made again with the column
/// ([`merge_streamed`], [`splice`]). Sources whose footers tell it
/// beforehand are given the column at once ([`copy_told`]).
#[derive(Debug)]
pub(crate) struct WantsCopy;

impl std::fmt::Display for WantsCopy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("rows written again are to have a copy of their short attributes, and the file has no column for one")
    }
}

impl std::error::Error for WantsCopy {}

/// Whether the sources' footers tell that rows to be written again may be
/// due a copy of their short attributes: a row group among them whose
/// map's values take [`TOLD_VALUE_BYTES`] bytes an entry or more as they
/// are stored, before compression. A footer counts no lengths of a map's
/// values, of which no statistics are kept, so this is a likelihood and no
/// proof, and it is told readily: a file given the copy's column whose
/// rows turn out to be due none has the column without an entry, two
/// column chunks a row group that hold nothing, and is read as a file
/// without one; a file not given it whose rows turn out to be due one is
/// found when they are read ([`WantsCopy`]), and the merge is made again.
fn copy_told(footers: &[&ParquetMetaData], shape: Shape, again: &[bool]) -> bool {
    let Some(own) = crate::batch::own_attributes(shape) else { return false };
    let mut i = 0;
    for footer in footers {
        let columns = footer.file_metadata().schema_descr();
        let leaves: Vec<usize> = (0..columns.num_columns()).filter(|&leaf| columns.column(leaf).path().parts().first().is_some_and(|root| root == own)).collect();
        for group in footer.row_groups() {
            i += 1;
            let (true, &[_, value]) = (again[i - 1], leaves.as_slice()) else { continue };
            let values = group.column(value);
            if values.num_values() > 0 && values.uncompressed_size() >= values.num_values().saturating_mul(TOLD_VALUE_BYTES) {
                return true;
            }
        }
    }
    false
}

/// See [`copy_told`]: half the length from which a value is long, the
/// least the values of a map can come to on average that has one long
/// value and one entry beside it. Rows are due a copy under it only where
/// each long value has several entries of a few bytes beside it, and are
/// then found when they are read. Eight times the length, as it was, left
/// a span of one prompt of 20 kB among 24 short attributes untold, at 820
/// bytes a value, of which the short ones are a twentieth.
const TOLD_VALUE_BYTES: i64 = crate::batch::LONG_VALUE as i64 / 2;

/// The copy of a row group being written again, kept until the row group
/// ends, when it is known whether its rows are to have one.
struct Again {
    /// The rows of each batch put to it.
    rows: Vec<usize>,
    /// The copy of each, while every one could be made and they are no
    /// more than [`COPY_HELD_MOST`] bytes: in a file with no column for a
    /// copy none is made, and this says only that every batch was counted.
    copies: Option<Vec<arrow::array::ArrayRef>>,
    /// The keys under which a value was long.
    long_keys: std::collections::BTreeSet<String>,
    held: crate::batch::Held,
}

/// The most bytes of short entries a merge keeps of one row group it is
/// writing again, to write as its copy: past it the row group has none.
const COPY_HELD_MOST: u64 = 256 << 20;

/// The most of them it keeps of a row group in which no value has been
/// long so far: past it the row group has no copy, whatever comes after.
/// Such a row group is not one of long values: for its rows to be due a
/// copy still, three times as many bytes of long values would have to
/// follow as it holds of short ones. And a table of short attributes whose
/// files have the copy's column, since one file of long values was merged
/// into them, would else hold every row group it writes again a second
/// time, to the end of each. Measured on rows of thirty-two short
/// attributes, 400 MiB of them to a row group: kept to this much, a merge
/// had the memory of one that keeps nothing (0.29 GiB resident at the
/// most); to 128 MiB, 0.41 GiB, and to 256 MiB, 0.57.
const NO_LONG_HELD_MOST: u64 = 32 << 20;

impl Again {
    /// Whether the copy of the row group can be kept still when rows that
    /// hold `held` are put to it. Once it cannot, nothing more is worked
    /// out for the row group ([`Copies::read`]).
    fn keeps(&self, held: &crate::batch::Held) -> bool {
        let short = self.held.short_bytes + held.short_bytes;
        short <= COPY_HELD_MOST && (self.held.long + held.long > 0 || short <= NO_LONG_HELD_MOST)
    }
}

impl Copies {
    /// For a file with the leaf columns of `written`, which was given the
    /// copy's column for the asking (`with_copy`) or has what its sources
    /// have, by a merge that does about copies what `copying` says.
    fn of(footers: &[&ParquetMetaData], shape: Shape, written: &parquet::schema::types::SchemaDescriptor, copying: Copying, with_copy: bool) -> Copies {
        let own = crate::batch::own_attributes(shape);
        let sources = footers.iter().map(|footer| crate::parquet_out::short_footer(footer)?.maps.remove(own?)).collect();
        let short = own.map(crate::batch::short_name);
        let leaves: Vec<usize> = (0..written.num_columns()).filter(|&leaf| short.as_deref().is_some_and(|short| written.column(leaf).path().parts().first().is_some_and(|root| root == short))).collect();
        let wants = copying == Copying::Found && !with_copy && own.is_some() && leaves.is_empty();
        Copies { own, leaves, sources, long_keys: Vec::new(), row_groups: Vec::new(), open: None, wants, made: copying != Copying::None }
    }

    /// Whether `name` is the copy's column, which the rows of a row group
    /// written again are given when the row group ends ([`Copies::end`]).
    fn is(&self, name: &str) -> bool {
        !self.leaves.is_empty() && self.own.is_some_and(|own| crate::batch::short_name(own) == name)
    }

    /// What source `s` said of its row group `g`, the keys by their places
    /// in the file being written.
    fn said(&mut self, s: usize, g: usize) -> Option<Vec<u32>> {
        let source = self.sources[s].as_ref()?;
        let long = source.row_groups.get(g)?.as_ref()?;
        let keys: Vec<String> = long.iter().filter_map(|at| source.long_keys.get(*at as usize)).cloned().collect();
        Some(keys.iter().map(|key| self.place(key)).collect())
    }

    /// The place of `key` among the keys the file's footer names.
    fn place(&mut self, key: &str) -> u32 {
        let at = match self.long_keys.iter().position(|known| known == key) {
            Some(at) => at,
            None => {
                self.long_keys.push(key.to_string());
                self.long_keys.len() - 1
            }
        };
        at as u32
    }

    /// Row group `g` of source `s` was copied as it is.
    fn copied(&mut self, s: usize, g: usize) {
        let said = self.said(s, g);
        self.row_groups.push(said);
    }

    /// `rows` are being put to the row group written again: the copy of
    /// their short attributes is made of them as they were read, and kept
    /// until the row group ends.
    fn read(&mut self, rows: &arrow::array::RecordBatch) {
        use arrow::array::AsArray;
        let Some(own) = self.own.filter(|_| !self.leaves.is_empty() || self.wants) else { return };
        let schema = rows.schema();
        let open = self.open.get_or_insert_with(|| Again { rows: Vec::new(), copies: Some(Vec::new()), long_keys: Default::default(), held: Default::default() });
        open.rows.push(rows.num_rows());
        // A process told to make no copies makes none of the rows it
        // writes again. And once the copy of a row group cannot be kept,
        // nothing more is worked out for it: its rows are counted, for the
        // entries without a value that stand where their copy would.
        if !self.made {
            open.copies = None;
        }
        if open.copies.is_none() {
            return;
        }
        let counted = rows.column_by_name(own).and_then(|map| map.as_map_opt()).and_then(|map| Some((map, crate::batch::Held::of(map)?)));
        let Some((map, held)) = counted.filter(|(_, held)| open.keeps(held)) else {
            open.copies = None;
            return;
        };
        if self.leaves.is_empty() {
            // The file has no column for a copy: what is kept is whether
            // the rows are due one, which mostly the lengths of their
            // values tell at once.
            if held.long > 0 {
                crate::batch::long_keys(map, &mut open.long_keys);
            }
            open.held.and(&held);
            return;
        }
        // Rows none of whose values is long have all of their map for a
        // copy: it is held as it was read, and nothing is made of it.
        let made = schema.column_with_name(&crate::batch::short_name(own)).and_then(|(_, field)| match held.long {
            0 => crate::batch::short_whole(field, map).map(|copy| (copy, Vec::new())),
            _ => crate::batch::short_made(field, map, &held),
        });
        match made {
            Some((copy, long_keys)) => {
                if let Some(copies) = open.copies.as_mut() {
                    copies.push(Arc::new(copy));
                }
                open.long_keys.extend(long_keys);
                open.held.and(&held);
            }
            None => open.copies = None,
        }
    }

    /// The row group being written again ends. In a file with the copy's
    /// column its rows are given theirs, through the writers of the file's
    /// leaf `columns`: the copy made of them where all of them together
    /// are to have one, and else a map without entries each, and the row
    /// group is said to have none.
    fn end(&mut self, schema: &arrow::datatypes::Schema, columns: &mut [ArrowColumnWriter]) -> Result<()> {
        let Some(open) = self.open.take() else {
            self.row_groups.push(None);
            return Ok(());
        };
        if self.leaves.is_empty() {
            // Rows that would have been given a copy, had the file a
            // column for one.
            if open.copies.is_some() && open.held.pays() && open.held.short_bytes <= COPY_HELD_MOST && open.long_keys.len() <= crate::batch::LONG_KEYS_MOST {
                return Err(WantsCopy.into());
            }
            self.row_groups.push(None);
            return Ok(());
        }
        let own = self.own.context("a copy of no map")?;
        let field = schema.field_with_name(&crate::batch::short_name(own))?;
        let pays = open.held.pays() && open.long_keys.len() <= crate::batch::LONG_KEYS_MOST;
        let made = open.copies.filter(|copies| pays && copies.len() == open.rows.len());
        let has = made.is_some();
        let copies: Vec<arrow::array::ArrayRef> = match made {
            Some(copies) => copies,
            None => open.rows.iter().map(|&rows| crate::batch::no_entries(field, rows)).collect::<Result<_>>()?,
        };
        for copy in &copies {
            let leaves = compute_leaves(field, copy)?;
            ensure!(leaves.len() == self.leaves.len(), "the copy of {own} has {} leaf columns and the file {}", leaves.len(), self.leaves.len());
            for (leaf, &at) in leaves.iter().zip(&self.leaves) {
                columns.get_mut(at).context("the copy's column has no writer")?.write(leaf)?;
            }
        }
        let said = has.then(|| open.long_keys.iter().map(|key| self.place(key)).collect::<Vec<u32>>()).map(|mut said| {
            said.sort_unstable();
            said
        });
        self.row_groups.push(said);
        Ok(())
    }

    /// The footer's entry, where a row group of the file has a copy.
    fn footer(self) -> Option<String> {
        let own = self.own?;
        if !self.row_groups.iter().any(Option::is_some) {
            return None;
        }
        let said = crate::batch::ShortCopy { long_keys: self.long_keys, row_groups: self.row_groups };
        Some(crate::batch::ShortFooter { maps: BTreeMap::from([(own.to_string(), said)]) }.json())
    }
}

/// A column chunk of `rows` rows none of which has the map it is of.
fn write_none(column: &mut parquet::file::writer::SerializedColumnWriter<'_>, rows: usize) -> Result<()> {
    use parquet::column::writer::ColumnWriter;
    let levels = vec![0i16; rows];
    let written = match column.untyped() {
        ColumnWriter::BoolColumnWriter(writer) => writer.write_batch(&[], Some(&levels), Some(&levels))?,
        ColumnWriter::Int64ColumnWriter(writer) => writer.write_batch(&[], Some(&levels), Some(&levels))?,
        ColumnWriter::DoubleColumnWriter(writer) => writer.write_batch(&[], Some(&levels), Some(&levels))?,
        ColumnWriter::ByteArrayColumnWriter(writer) => writer.write_batch(&[], Some(&levels), Some(&levels))?,
        _ => bail!("a column of a kind no map of typed values has"),
    };
    ensure!(written == 0, "{written} values written for rows that have none");
    Ok(())
}

/// The columns whose strings a writer keeps once in each row group, however
/// often the rows say them, and ends a row group for
/// ([`crate::parquet_out::Groups::of`]): what a resource and a scope say, and
/// what a metric does of its points ([`crate::batch::SaidCol`]).
const KEPT: [&[&str]; 11] = [
    &[crate::batch::col::RESOURCE_ATTRIBUTES, "key_value", "key"],
    &[crate::batch::col::RESOURCE_ATTRIBUTES, "key_value", "value"],
    &[crate::batch::col::SCOPE_ATTRIBUTES, "key_value", "key"],
    &[crate::batch::col::SCOPE_ATTRIBUTES, "key_value", "value"],
    &[crate::batch::col::SERVICE_NAME],
    &[crate::batch::col::RESOURCE_SCHEMA_URL],
    &[crate::batch::col::SCOPE_SCHEMA_URL],
    &[crate::batch::col::SCOPE_NAME],
    &[crate::batch::col::SCOPE_VERSION],
    &[crate::points::col::METRIC_DESCRIPTION],
    &[crate::points::col::METRIC_UNIT],
];

/// The most bytes of strings that a row group a merge puts together keeps
/// once of a column: what a writer lets one keep where its rows say too
/// little again within less.
const LONGEST_KEPT: u64 = (8 << 20) * crate::parquet_out::LONGER as u64;

/// Of a source's row group, each of [`KEPT`] that it does keep once: where it
/// is among the columns, and its bytes unpacked, which its strings are no more
/// than. Not one that says them in full, or each about once.
fn kept_once(footer: &ParquetMetaData, group: usize) -> [Option<(usize, u64)>; KEPT.len()] {
    let columns = footer.row_group(group).columns();
    let mut kept = [None; KEPT.len()];
    for (at, in_full) in room::held(footer, group, |column| KEPT.iter().any(|path| path[0] == column)) {
        let Some(which) = KEPT.iter().position(|path| columns[at].column_path().parts() == *path) else { continue };
        let unpacked = columns[at].uncompressed_size().max(0) as u64;
        if in_full.is_some_and(|in_full| in_full >= crate::parquet_out::REPEATED as u64 * unpacked) {
            kept[which] = Some((at, unpacked));
        }
    }
    kept
}

/// What the row group being put together keeps once of each of [`KEPT`].
///
/// A dictionary past its limit is given up, and the strings after it are
/// written each in its row. The writer ended its row groups before that
/// ([`crate::parquet_out::Groups::of`]), and a merge that puts them together
/// again undid it: 1,000 pods with 10,000 bytes of their own each were files
/// of 9.5 MB and a merged one of 240. So it ends one where the next would
/// have it keep more than one may: the strings that both have are kept once,
/// and there are never more row groups than there were.
#[derive(Default)]
struct Once {
    /// Whether each of the sources' row groups is of a row group that may
    /// come to keep more than it may: of any other nothing is looked at.
    looked: Vec<bool>,
    /// For each row group looked at, by the last of the sources' row groups
    /// it is put together of: how many times it may be ended at the most
    /// ([`Once::ends_most`]).
    ends: Vec<(usize, usize)>,
    /// The most bytes a dictionary may be: what is let mostly, or more where
    /// a source's is longer already.
    most: u64,
    /// The strings met, their bytes, and how many of those are of long ones.
    met: [HashSet<u64>; KEPT.len()],
    bytes: [u64; KEPT.len()],
    long: [u64; KEPT.len()],
}

impl Once {
    fn of(footers: &[&ParquetMetaData], layout: &Layout, most: usize) -> Once {
        let kept = footers.iter().flat_map(|f| (0..f.num_row_groups()).map(|g| kept_once(f, g)));
        let kept: Vec<_> = kept.zip(&layout.again).map(|(kept, again)| if *again { kept } else { [None; KEPT.len()] }).collect();
        let longest = kept.iter().flatten().flatten().map(|&(_, bytes)| bytes).max().unwrap_or(0);
        let mut once = Once { looked: vec![false; kept.len()], most: longest.max(most as u64), ..Once::default() };
        let mut begins = 0;
        for end in (0..kept.len()).filter(|&i| layout.ends[i]) {
            let all = |column: usize| kept[begins..=end].iter().filter_map(|kept| kept[column]).map(|(_, bytes)| bytes).sum::<u64>();
            let may = end > begins && (0..KEPT.len()).any(|column| all(column) >= once.most);
            once.looked[begins..=end].fill(may);
            if may {
                once.ends.push((end, Once::ends_most((0..KEPT.len()).map(all), once.most).min(end - begins)));
            }
            begins = end + 1;
        }
        once
    }

    /// How many times a row group put together of sources whose columns
    /// keep `all` bytes once, summed source by source, may be ended at the
    /// most, where each is ended before a source whose strings new to it
    /// come to `most` with its own ([`Once::ends_before`]). Those of each
    /// end are of the sources since the end before it and of the one it
    /// ends before, so a source's bytes are in two of them at the most:
    /// a column is the cause of no more ends than twice its bytes are
    /// `most`. Sources that keep the same strings keep them once in the
    /// row group, and end it no more than they would alone; counted by
    /// their bytes, as this does, they may be counted more.
    fn ends_most(all: impl Iterator<Item = u64>, most: u64) -> usize {
        all.map(|bytes| (bytes.saturating_mul(2) / most.max(1)) as usize).sum()
    }

    /// Takes in what the sources' `i`th row group keeps once, the `group`th
    /// of its file. Says whether the one being put together is to end before
    /// it, which then begins the next.
    fn ends_before(&mut self, i: usize, footer: &ParquetMetaData, group: usize, window: &Window) -> Result<bool> {
        if !self.looked.get(i).is_some_and(|looked| *looked) {
            return Ok(false);
        }
        let mut ends = false;
        let mut kept: [Vec<(u64, u64)>; KEPT.len()] = Default::default();
        for (column, at) in kept_once(footer, group).into_iter().enumerate().filter_map(|(column, kept)| Some((column, kept?.0))) {
            kept[column] = room::kept_once(Arc::new(window.view()), footer, group, at)?.iter().map(|string| (hash_of(string), string.len() as u64 + 4)).collect();
            let more = |least: u64| kept[column].iter().filter(|(string, bytes)| *bytes >= least && !self.met[column].contains(string)).map(|(_, bytes)| bytes).sum::<u64>();
            let (all, long) = (self.bytes[column] + more(0), self.long[column] + more(crate::parquet_out::LONG as u64));
            // Names and ids, however many, are little when they are written
            // in full, and pack well: they are, as a writer does.
            ends |= self.bytes[column] > 0 && all >= self.most && long >= all / 2;
        }
        if ends {
            self.ended();
        }
        for (column, strings) in kept.into_iter().enumerate() {
            for (string, bytes) in strings {
                if self.met[column].insert(string) {
                    self.bytes[column] += bytes;
                    self.long[column] += if bytes >= crate::parquet_out::LONG as u64 { bytes } else { 0 };
                }
            }
        }
        Ok(ends)
    }

    /// The row group ended.
    fn ended(&mut self) {
        (self.met, self.bytes, self.long) = Default::default();
    }
}

fn hash_of(string: &[u8]) -> u64 {
    use std::hash::Hasher;
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    hasher.write(string);
    hasher.finish()
}

/// What a merge makes of its sources' row groups, in their order.
struct Layout {
    /// Those written again: a small one beside a small one ([`Together`]).
    /// One alone would gain nothing.
    again: Vec<bool>,
    /// Those the row group of the merged file that they are put in ends
    /// with: each that is copied, and of those written again the last of
    /// each row group made of them.
    ends: Vec<bool>,
    /// The merged file's row groups of few rows and few stored bytes
    /// ([`Together::most`]).
    small: usize,
    /// Whether the row group that each source's row group ends is one of
    /// those.
    small_at: Vec<bool>,
}

impl Layout {
    fn of(footers: &[&ParquetMetaData], together: Together) -> Layout {
        let rows: Vec<usize> = footers.iter().flat_map(|f| f.row_groups()).map(|g| g.num_rows() as usize).collect();
        // Their stored bytes, as each footer has them.
        let stored: Vec<u64> = footers.iter().flat_map(|f| f.row_groups()).map(|g| g.compressed_size().max(0) as u64).collect();
        // And what the widest column of each is once it is read.
        let held_read: Vec<u64> = footers.iter().flat_map(|f| (0..f.num_row_groups()).map(|g| room::widest_read(f, g).unwrap_or(u64::MAX))).collect();
        // One that keeps once more than any row group is let is copied: put
        // beside others it would keep more, or be written in full.
        let long: Vec<bool> = footers.iter().flat_map(|f| (0..f.num_row_groups()).map(|g| kept_once(f, g).iter().flatten().any(|&(_, bytes)| bytes > LONGEST_KEPT))).collect();
        let small = |i: usize| rows[i] < together.small_rows && stored[i] < together.small_bytes && held_read[i] <= together.held / 2 && !long[i];
        let again: Vec<bool> = (0..rows.len()).map(|i| small(i) && ((i > 0 && small(i - 1)) || (i + 1 < rows.len() && small(i + 1)))).collect();
        // The rows written again that follow each row group with none copied
        // between, and their stored bytes.
        let mut left = vec![(0usize, 0u64); rows.len()];
        for i in (0..rows.len().saturating_sub(1)).rev() {
            left[i] = if again[i + 1] { (rows[i + 1] + left[i + 1].0, stored[i + 1] + left[i + 1].1) } else { (0, 0) };
        }
        let mut layout = Layout { ends: vec![true; rows.len()], again, small: 0, small_at: vec![false; rows.len()] };
        // The rows of the row group being put together, the stored bytes its
        // sources' had, and those of them that the rows read at one time may
        // lie in, once the next one's are beside them.
        let (mut held, mut held_bytes, mut near) = (0usize, 0u64, VecDeque::<usize>::new());
        for i in 0..rows.len() {
            held += rows[i];
            held_bytes += stored[i];
            if layout.again[i] {
                // It ends where what follows is copied, and when it is
                // full, by its rows or by its bytes: unless what is left
                // would itself be a small one.
                let full = held >= together.rows || held_bytes >= together.bytes;
                let (left_rows, left_bytes) = left[i];
                let left_is_small = left_rows < together.small_rows && left_bytes < together.small_bytes;
                // Or where those read at one time would hold too much with
                // the next beside them, whatever is left.
                near.push_back(i);
                while near.len() > 1 && near.iter().skip(1).map(|&i| rows[i]).sum::<usize>() >= room::READ_ROWS {
                    near.pop_front();
                }
                let wide = left_rows > 0 && near.iter().chain([&(i + 1)]).fold(0u64, |sum, &i| sum.saturating_add(held_read[i])) > together.held;
                layout.ends[i] = left_rows == 0 || wide || (full && !left_is_small);
            }
            if layout.ends[i] {
                layout.small_at[i] = held < FEW_ROWS && held_bytes < SMALL_GROUP_BYTES;
                layout.small += usize::from(layout.small_at[i]);
                (held, held_bytes) = (0, 0);
                near.clear();
            }
        }
        layout
    }

    /// The small row groups a merge of `footers` may write at the most: the
    /// layout's, where a row group put together of several that [`Once`] may
    /// end counts as one more for each time it may be ended, each part
    /// counted small ([`Once::ends_most`]). That is what the bound of
    /// [`Together::most`] counts, before anything is written: counted as
    /// the layout has them, files of more than the bound were made, and
    /// none of them was named full. Counted as one for each of the sources'
    /// row groups, a merge of sources that all say the same long strings,
    /// which make one row group, was named full of them.
    fn small_at_most(footers: &[&ParquetMetaData], together: Together) -> usize {
        let layout = Layout::of(footers, together);
        if !layout.again.contains(&true) {
            return layout.small;
        }
        let once = Once::of(footers, &layout, crate::parquet_out::ParquetOptions::default().dictionary_page_bytes);
        once.ends.iter().fold(layout.small, |small, &(end, ends)| small + ends + 1 - usize::from(layout.small_at[end]))
    }
}

/// How a merged file is named: `m-` and an id, after what says whose rows
/// they are ([`crate::batch::merged_prefix`]), and where it is full of small
/// row groups with that said last ([`crate::batch::is_full`]).
fn merged_name(prefix: &str, full: bool) -> String {
    format!("{prefix}m-{}{}", uuid::Uuid::now_v7().simple(), if full { crate::batch::FULL_SUFFIX } else { "" })
}

/// A merge whose sources would make one file of more small row groups than a
/// file is made with ([`Together::most`]): how many of the sources, in their
/// order, go to each of the files made in its place ([`merge_within`]).
/// Nothing was written.
#[derive(Debug)]
struct Crowded(Vec<usize>);

impl std::fmt::Display for Crowded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "a merge's row groups are more than one file is made with: its sources go to {} files", self.0.len())
    }
}

impl std::error::Error for Crowded {}

/// Whether the file made of these sources is one that no merge takes again
/// for its small row groups: it has half as many as a file is made with, or
/// more. Where it would have more than that the merge is of several files,
/// and says so ([`Crowded`]); one source alone is copied whatever it has.
///
/// Such merges end. A file is ended where the next source would take it
/// past what one is made with, so it has half as many itself, and is taken
/// by no merge again, or that source has: and then the source is none that a
/// merge made, which would have been full, and what is made of it is one.
fn is_full_of(footers: &[&ParquetMetaData], together: Together) -> Result<bool> {
    let small = Layout::small_at_most(footers, together);
    if small <= together.most || footers.len() == 1 {
        return Ok(small >= together.most / 2);
    }
    // What a source adds to a file is no more than it has itself.
    let own = |footer: &ParquetMetaData| footer.row_groups().iter().filter(|g| (g.num_rows() as usize) < FEW_ROWS && (g.compressed_size().max(0) as u64) < SMALL_GROUP_BYTES).count();
    let (mut files, mut begins, mut most) = (Vec::new(), 0, 0);
    for (at, footer) in footers.iter().enumerate() {
        let more = own(footer);
        if at > begins && most + more > together.most {
            most = Layout::small_at_most(&footers[begins..at], together);
            if most + more > together.most {
                files.push(at - begins);
                (begins, most) = (at, 0);
            }
        }
        most += more;
    }
    files.push(footers.len() - begins);
    Err(Crowded(files).into())
}

#[cfg(test)]
thread_local! {
    /// The most rows [`splice_into`] has held at one time to write them again.
    static READ_AT_ONCE: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Ends the row group that was put together of several, written by `columns`.
fn end_together<W: Write + Send>(writer: &mut SerializedFileWriter<W>, copies: &mut Copies, schema: &arrow::datatypes::Schema, mut columns: Vec<ArrowColumnWriter>) -> Result<()> {
    copies.end(schema, &mut columns)?;
    let mut row_group = writer.next_row_group()?;
    for column in columns {
        column.close()?.append_to_row_group(&mut row_group)?;
    }
    row_group.close()?;
    Ok(())
}

/// Write to `out` one Parquet file holding the row groups of every source,
/// in order, from the part of its file that `part` gives for a source's
/// row group: their column chunks copied as they are, but for the small
/// row groups that `together` has written again as one. `footers` and
/// `paths` are the sources'. Returns the footer written and the rows
/// written again. The sources have the same columns, but for the maps of
/// typed values each left out and the copy of the short attributes that
/// some made ([`Joined`]).
fn splice_into<W: Write + Send>(out: W, footers: &[&ParquetMetaData], paths: &[&str], shape: Shape, together: Together, copying: Copying, part: &mut dyn FnMut(usize, usize) -> Result<Arc<Window>>) -> Result<(ParquetMetaData, u64)> {
    let first = *footers.first().context("nothing to merge")?;
    // Which of the row groups are written again, and which are put together.
    let layout = Layout::of(footers, together);
    let (again, ends) = (&layout.again, &layout.ends);
    let mut once = Once::default();
    // The file's columns: its sources', and one for the copy of the short
    // attributes where a source has one, where the rows written again were
    // found to be due one ([`Copying::Given`]), and where the footers tell
    // it: never for the asking of a process told to make no copies.
    let with_copy = match copying {
        Copying::None => false,
        Copying::Found => copy_told(footers, shape, again),
        Copying::Given => true,
    };
    let joined = Joined::of(footers, paths, shape, with_copy)?;

    // Each row group that is copied stays sorted as its file was; the
    // footer says so only when every source did, and none was written
    // again.
    let sorting = first.row_groups().first().and_then(|g| g.sorting_columns().cloned());
    let sorted_alike = footers.iter().flat_map(|f| f.row_groups()).all(|g| g.sorting_columns().is_some() == sorting.is_some());
    let properties = match again.iter().any(|again| *again) {
        false => WriterProperties::builder()
            .set_created_by(concat!("siglake ", env!("CARGO_PKG_VERSION")).to_string())
            .set_sorting_columns(if sorted_alike { sorting } else { None })
            .build(),
        // The row groups written again are encoded as a worker encodes
        // them, with the compression of the first source.
        true => {
            let options = crate::parquet_out::ParquetOptions { order: crate::parquet_out::RowOrder::Arrival, ..Default::default() };
            let mut properties = crate::parquet_out::writer_properties_builder(&options, shape)?;
            if let Some(column) = first.row_groups().first().and_then(|g| g.columns().first()) {
                properties = properties.set_compression(column.compression());
            }
            // One is as long as a source's is, or as one mostly may be.
            once = Once::of(footers, &layout, options.dictionary_page_bytes);
            for path in KEPT {
                properties = properties.set_column_dictionary_page_size_limit(parquet::schema::types::ColumnPath::from(path.iter().map(|part| part.to_string()).collect::<Vec<_>>()), once.most as usize);
            }
            properties.build()
        }
    };

    let root = match &joined {
        Some(joined) => joined.root.clone(),
        None => first.file_metadata().schema_descr().root_schema_ptr(),
    };
    let mut copies = Copies::of(footers, shape, &parquet::schema::types::SchemaDescriptor::new(root.clone()), copying, with_copy);
    let mut writer = SerializedFileWriter::new(out, root, Arc::new(properties))?;
    // What reading a source's rows and writing them again takes: made when
    // the first such row group comes.
    let mut readers: Vec<Option<ArrowReaderMetadata>> = vec![None; footers.len()];
    let mut encoders: Option<(ArrowRowGroupWriterFactory, arrow::datatypes::SchemaRef)> = None;
    // The row group being put together: a writer a column.
    let mut open: Option<Vec<ArrowColumnWriter>> = None;
    let (mut i, mut again_rows, mut long) = (0usize, 0u64, Vec::new());
    for (s, footer) in footers.iter().enumerate() {
        let page_index = footer.page_index();
        for (g, group) in footer.row_groups().iter().enumerate() {
            let window = part(s, g)?;
            // How many of its rows are read at one time is said of the row
            // group it is written to.
            let fits = room::fits_of(|| window.view(), footer, g);
            if again[i] {
                // What the rows before it keep once and what it does may be
                // more than one row group keeps.
                if once.ends_before(i, footer, g, &window)? {
                    if let (Some(columns), Some((_, schema))) = (open.take(), &encoders) {
                        end_together(&mut writer, &mut copies, schema, columns)?;
                    }
                }
                if readers[s].is_none() {
                    readers[s] = Some(ArrowReaderMetadata::try_new(Arc::new(ParquetMetaData::clone(footer)), ArrowReaderOptions::new()).with_context(|| format!("read the columns of {}", paths[s]))?);
                }
                let reader = readers[s].clone().context("a source with nothing to read it by")?;
                if encoders.is_none() {
                    let schema = joined.as_ref().map_or(reader.schema(), |joined| &joined.arrow).clone();
                    encoders = Some((ArrowRowGroupWriterFactory::try_new(&writer, schema.clone())?, schema));
                }
                let (factory, schema) = encoders.as_ref().context("nothing to write rows again with")?;
                if open.is_none() {
                    open = Some(factory.create_column_writers(writer.flushed_row_groups().len())?);
                }
                let columns = open.as_mut().context("no row group to write rows to")?;
                let batches = room::rows_of(window.view(), reader, g, &fits, room::READ_ROWS)?;
                for batch in batches {
                    let batch = batch.with_context(|| format!("read row group {g} of {}", paths[s]))?;
                    #[cfg(test)]
                    READ_AT_ONCE.set(READ_AT_ONCE.get().max(batch.num_rows()));
                    // The rows of a source without a map the file has
                    // have none of it.
                    let batch = if joined.is_some() { crate::batch::with_typed(&batch, schema)? } else { batch };
                    // And the copy of their short attributes is made of
                    // them, as they were read: it is written when the row
                    // group ends, for all its rows or for none.
                    copies.read(&batch);
                    let mut at = 0usize;
                    for (field, column) in schema.fields().iter().zip(batch.columns()) {
                        if copies.is(field.name()) {
                            at += copies.leaves.len();
                            continue;
                        }
                        for leaf in compute_leaves(field, column)? {
                            columns.get_mut(at).context("a column with no writer")?.write(&leaf)?;
                            at += 1;
                        }
                    }
                }
                again_rows += group.num_rows() as u64;
                long.push((writer.flushed_row_groups().len(), fits));
                if ends[i] {
                    end_together(&mut writer, &mut copies, schema, open.take().context("no row group to end")?)?;
                    once.ended();
                }
            } else {
                long.push((writer.flushed_row_groups().len(), fits));
                let mut row_group = writer.next_row_group()?;
                // Each column of the file from where the source has it.
                let all: Vec<Option<usize>>;
                let places: &[Option<usize>] = match &joined {
                    Some(joined) => &joined.places[s],
                    None => {
                        all = (0..group.columns().len()).map(Some).collect();
                        &all
                    }
                };
                for place in places {
                    let Some(c) = *place else {
                        let mut none = row_group.next_column()?.context("a column with no writer")?;
                        write_none(&mut none, group.num_rows() as usize)?;
                        none.close()?;
                        continue;
                    };
                    let column = group.column(c);
                    let close = ColumnCloseResult {
                        bytes_written: column.compressed_size() as u64,
                        rows_written: group.num_rows() as u64,
                        metadata: column.clone(),
                        bloom_filter: None,
                        column_index: page_index.and_then(|index| index.column_index(g, c)).cloned(),
                        offset_index: page_index.and_then(|index| index.offset_index(g, c)).cloned(),
                    };
                    row_group.append_column(&*window, close)?;
                }
                row_group.close()?;
                copies.copied(s, g);
            }
            i += 1;
        }
    }
    ensure!(open.is_none(), "a row group was left unwritten");

    // What the footers carry besides the rows: the Arrow schema, which is the
    // same in each, and the counts, which add up.
    let value_of = |footer: &ParquetMetaData, key: &str| -> Option<String> {
        footer.file_metadata().key_value_metadata()?.iter().find(|kv| kv.key == key)?.value.clone()
    };
    let arrow_schema = match &joined {
        Some(joined) => Some(parquet::arrow::encode_arrow_schema(&joined.arrow)),
        None => value_of(first, parquet::arrow::ARROW_SCHEMA_META_KEY),
    };
    if let Some(arrow_schema) = arrow_schema {
        writer.append_key_value_metadata(KeyValue::new(parquet::arrow::ARROW_SCHEMA_META_KEY.to_string(), arrow_schema));
    }
    if let Some(said) = room::fits_said(&long) {
        writer.append_key_value_metadata(KeyValue::new(room::WIDE_KEY.to_string(), said));
    }
    // And what each row group's copy of the short attributes is without.
    if let Some(said) = copies.footer() {
        writer.append_key_value_metadata(KeyValue::new(crate::batch::SHORT_FOOTER_KEY.to_string(), said));
    }
    if let Some(minutes) = footers.iter().map(|f| value_of(f, TIME_BUCKETS_KEY)).collect::<Option<Vec<_>>>() {
        let mut sum: BTreeMap<i64, u64> = BTreeMap::new();
        for minutes in &minutes {
            for (start, rows) in index::decode_minutes(minutes)? {
                *sum.entry(start).or_insert(0) += rows;
            }
        }
        writer.append_key_value_metadata(KeyValue::new(TIME_BUCKETS_KEY.to_string(), index::minutes_json(&sum)));
    }
    if let Some(counts) = footers.iter().map(|f| value_of(f, GROUP_COUNTS_KEY)).collect::<Option<Vec<_>>>() {
        let counts: Vec<BTreeMap<String, ColumnCounts>> = counts.iter().map(|c| index::decode_group_counts(c)).collect::<Result<_>>()?;
        // A column is counted only where every source counted it and the
        // values together are not too many: a partial count would be wrong.
        let mut sum: BTreeMap<String, ColumnCounts> = BTreeMap::new();
        for name in counts[0].keys().filter(|name| counts.iter().all(|c| c.contains_key(*name))) {
            let mut column = ColumnCounts::default();
            for source in &counts {
                column.nulls += source[name].nulls;
                for (value, rows) in &source[name].values {
                    *column.values.entry(value.clone()).or_insert(0) += rows;
                }
            }
            if column.values.len() <= GROUP_COUNT_CAP && column.bytes() <= GROUP_COUNT_BYTES {
                sum.insert(name.clone(), column);
            }
        }
        if let Some(blob) = index::encode_group_counts(&sum)? {
            writer.append_key_value_metadata(KeyValue::new(GROUP_COUNTS_KEY.to_string(), blob));
        }
    }
    Ok((writer.close()?, again_rows))
}

/// Bytes of a source's index: lent from the whole of it, or read from the
/// store for the asking.
enum Taken<'a> {
    Lent(&'a [u8]),
    Read(Bytes),
}

impl std::ops::Deref for Taken<'_> {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        match self {
            Taken::Lent(bytes) => bytes,
            Taken::Read(bytes) => bytes,
        }
    }
}

/// An index in the store, for a merge that reads it as it walks it.
struct InStore {
    store: Store,
    key: StorePath,
    /// Where the index begins in its file.
    blob_at: u64,
    /// The fewest and the most bytes one request asks for.
    step: (u64, u64),
    runtime: tokio::runtime::Handle,
    /// The nanoseconds the walk has waited for bytes of it to come.
    waited: std::sync::atomic::AtomicU64,
}

/// A request under way, and not any further once nobody waits for it.
struct Asked(tokio::task::JoinHandle<Result<Bytes>>);

impl Drop for Asked {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Requests a [`Forward`] keeps under way beyond what was asked of it.
const AHEAD: usize = 2;

#[cfg(test)]
thread_local! {
    /// What the walks of this thread ask of the store, for as long as a
    /// test keeps it: the object and its bytes, in the order asked.
    static ASKED_HERE: std::cell::RefCell<Option<Vec<(String, Range<u64>)>>> = const { std::cell::RefCell::new(None) };
}

/// One section of a row group of an index in the store, read forward.
///
/// A merge walks a row group's terms in order, and what it wants of each of
/// the row group's sections then lies after what it wanted before. So a
/// section is asked of the store a step at a time, a little ahead of the
/// walk, and what the walk has passed is let go: of a section of any length
/// a few steps are held.
struct Forward {
    /// Where the section ends in the file: nothing is read ahead past it.
    end: u64,
    /// The bytes one request asks for.
    step: u64,
    /// What has come and is not let go: where each begins in the file, one
    /// after another.
    here: VecDeque<(u64, Bytes)>,
    /// What is on its way, following that.
    coming: VecDeque<(Range<u64>, Asked)>,
    /// The first byte not asked for yet.
    next: u64,
}

impl Forward {
    /// Over `section` of the file, in requests of between `least` and
    /// `most` bytes.
    fn new(section: Range<u64>, (least, most): (u64, u64)) -> Forward {
        let step = ((section.end - section.start) / 16).clamp(least.max(1), most.max(least).max(1));
        Forward { end: section.end, step, here: VecDeque::new(), coming: VecDeque::new(), next: section.start }
    }

    /// Ask the store for what follows, as far as `to`.
    fn ask(&mut self, of: &InStore, to: u64) {
        let range = self.next..to;
        #[cfg(test)]
        ASKED_HERE.with_borrow_mut(|asked| {
            if let Some(asked) = asked {
                asked.push((of.key.to_string(), range.clone()));
            }
        });
        let (store, key, asked) = (of.store.clone(), of.key.clone(), range.clone());
        let fetch = of.runtime.spawn(async move {
            let bytes = store.store.get_range(&key, asked.clone()).await.with_context(|| format!("fetch bytes {} to {} of {key}", asked.start, asked.end))?;
            ensure!(bytes.len() as u64 == asked.end - asked.start, "{key} gave {} bytes of the {} asked for", bytes.len(), asked.end - asked.start);
            Ok(bytes)
        });
        self.coming.push_back((range, Asked(fetch)));
        self.next = to;
    }

    /// Ask for the section's first steps: a walk that begins need not wait
    /// for each of its sources' sections in turn.
    fn begin(&mut self, of: &InStore) {
        while self.coming.len() < AHEAD && self.next < self.end {
            let to = (self.next + self.step).min(self.end);
            self.ask(of, to);
        }
    }

    /// Ask now for bytes `range` of the file, which the walk is about to
    /// read, as far as they are not asked for: nothing is waited for. A
    /// term with a long list is in many sources, and each is then on its
    /// way before the first is waited for.
    fn want(&mut self, of: &InStore, range: Range<u64>) {
        if range.start <= self.next && self.next < range.end {
            self.ask(of, range.end);
        }
    }

    /// Bytes `range` of the file. Not from a task of the runtime: it waits.
    fn read(&mut self, of: &InStore, range: Range<u64>) -> Result<Bytes> {
        if range.start >= range.end {
            return Ok(Bytes::new());
        }
        // What lies before it is let go.
        while self.here.front().is_some_and(|(at, bytes)| at + bytes.len() as u64 <= range.start) {
            self.here.pop_front();
        }
        if self.here.is_empty() {
            while self.coming.front().is_some_and(|(asked, _)| asked.end <= range.start) {
                self.coming.pop_front();
            }
        }
        // Before what is held, or past what was asked for: not what a walk
        // in order wants next. Begin again from there.
        let from = self.here.front().map(|(at, _)| *at).or(self.coming.front().map(|(asked, _)| asked.start)).unwrap_or(self.next);
        if range.start < from || range.start > self.next {
            self.here.clear();
            self.coming.clear();
            self.next = range.start;
        }
        while self.here.back().is_none_or(|(at, bytes)| at + (bytes.len() as u64) < range.end) {
            // What is wanted and not asked for yet, in one request however
            // long it is.
            if self.next < range.end {
                let to = range.end.max((self.next + self.step).min(self.end.max(range.end)));
                self.ask(of, to);
            }
            let (asked, mut fetch) = self.coming.pop_front().context("index: nothing more of a section is on its way")?;
            #[cfg(test)]
            crate::stops::here("a step of an index", of.key.as_ref());
            let waiting = Instant::now();
            let bytes = waited(&of.runtime, &mut fetch.0)?.map_err(|err| anyhow::anyhow!("a fetch stopped: {err}"))??;
            of.waited.fetch_add(waiting.elapsed().as_nanos() as u64, std::sync::atomic::Ordering::Relaxed);
            self.here.push_back((asked.start, bytes));
        }
        while self.coming.len() < AHEAD && self.next < self.end {
            let to = (self.next + self.step).min(self.end);
            self.ask(of, to);
        }
        let (len, (at, first)) = ((range.end - range.start) as usize, self.here.front().context("index: nothing of a section is at hand")?);
        let skip = (range.start - at) as usize;
        if skip + len <= first.len() {
            return Ok(first.slice(skip..skip + len));
        }
        // Across requests: put together.
        let mut out = Vec::with_capacity(len);
        for (at, bytes) in &self.here {
            let (start, stop) = (range.start.max(*at), range.end.min(at + bytes.len() as u64));
            if start < stop {
                out.extend_from_slice(&bytes[(start - at) as usize..(stop - at) as usize]);
            }
        }
        ensure!(out.len() == len, "index: {} bytes of a section were at hand of the {len} wanted", out.len());
        Ok(Bytes::from(out))
    }
}

/// The sections of a row group in the order they lie in the index: its long
/// postings, its dictionary blocks with the short postings after each, its
/// long positions, and its blocks' short positions.
const LONG_POSTINGS: usize = 0;
const DICTIONARY: usize = 1;
const LONG_POSITIONS: usize = 2;
const SHORT_POSITIONS: usize = 3;

/// Where the sections of a row group lie in its index, as its blocks say.
fn sections_of(group: &Group) -> [Range<u64>; 4] {
    let mut sections = [u64::MAX..0, u64::MAX..0, u64::MAX..0, u64::MAX..0];
    let mut widen = |section: usize, range: Range<u64>| {
        if range.start < range.end {
            sections[section] = sections[section].start.min(range.start)..sections[section].end.max(range.end);
        }
    };
    for block in &group.blocks {
        widen(LONG_POSTINGS, block.large.clone());
        widen(DICTIONARY, block.dict.range());
        widen(DICTIONARY, block.postings.range());
        widen(LONG_POSITIONS, block.large_positions.clone());
        widen(SHORT_POSITIONS, block.positions.range());
    }
    sections.map(|section| if section.start < section.end { section } else { 0..0 })
}

/// Where a segment's bytes come from.
enum Reads<'a> {
    /// The index, whole.
    Whole(&'a [u8]),
    /// The store, each section of the row group read forward.
    Store(&'a InStore, Box<[Forward; 4]>),
}

impl<'a> Reads<'a> {
    /// Bytes `range` of the index, which lie in `section` of the row group.
    fn take(&mut self, section: usize, range: Range<u64>) -> Result<Taken<'a>> {
        match self {
            Reads::Whole(blob) => {
                let blob: &'a [u8] = *blob;
                Ok(Taken::Lent(blob.get(range.start as usize..range.end as usize).context("index: a section lies outside the index")?))
            }
            Reads::Store(of, forward) => Ok(Taken::Read(forward[section].read(of, of.blob_at + range.start..of.blob_at + range.end)?)),
        }
    }

    /// Ask the store for the beginning of each section.
    fn begin(&mut self) {
        if let Reads::Store(of, forward) = self {
            for section in forward.iter_mut() {
                section.begin(of);
            }
        }
    }

    /// Ask the store now for bytes `range` of the index, in `section`,
    /// which are about to be taken.
    fn want(&mut self, section: usize, range: Range<u64>) {
        if let Reads::Store(of, forward) = self {
            forward[section].want(of, of.blob_at + range.start..of.blob_at + range.end);
        }
    }
}

/// What a merge has of a source's index before it walks it.
struct Head<'a> {
    /// Where it is, for whoever is told what is wrong with it.
    named: Arc<str>,
    /// The rows of its data file.
    rows: u64,
    /// What its file's footer says of the index.
    meta: serde_json::Value,
    directory: Directory,
    /// Its keys' table and their buckets, when its file holds keys, and
    /// what the file says they are of.
    keys: Option<(Taken<'a>, KeysAt<'a>)>,
    keys_of: Option<(Option<String>, String)>,
    from: HeadFrom<'a>,
}

/// Where the buckets of a source's keys are: at hand, or these bytes of
/// its index file in the store.
enum KeysAt<'a> {
    Lent(&'a [u8]),
    InStore(Range<u64>),
}

/// Where the rest of an index is.
enum HeadFrom<'a> {
    /// At hand: the index, whole.
    Whole(&'a [u8]),
    Store(InStore),
}

impl<'a> Head<'a> {
    /// Of the index file `named`, which is at hand and whose data file holds
    /// `rows` rows.
    fn of_file(named: &str, file: &'a [u8], rows: u64) -> Result<Head<'a>> {
        let read = || -> Result<Head<'a>> {
            let (meta, blob) = index::puffin_blob(file)?;
            ensure!(blob.len() >= TRAILER_LEN, "index: too short");
            let trailer = Trailer::parse(blob)?;
            let place = trailer.directory_within(blob.len() as u64)?;
            let directory = Self::directory(&meta, &blob[place.start as usize..place.end as usize], &trailer, rows)?;
            let keys = index::puffin_keys(file)?.map(|(table, buckets)| (Taken::Lent(table), KeysAt::Lent(buckets)));
            Ok(Head { named: named.into(), rows, meta, directory, keys, keys_of: index::puffin_keys_of(file)?, from: HeadFrom::Whole(blob) })
        };
        read().with_context(|| format!("read the index {named}"))
    }

    /// Of an index as a merge was given it. The end of the file is let go
    /// as its directory is read: what it holds stands in that, and of its
    /// keys the table is taken out.
    fn of(named: &Arc<str>, at: &'a mut IndexAt, rows: u64, store: &Store, runtime: &tokio::runtime::Handle, step: (u64, u64)) -> Result<Head<'a>> {
        match at {
            IndexAt::Whole(file) => Self::of_file(named, file, rows),
            IndexAt::Store(remote) => {
                let directory = Self::directory(&remote.meta, &std::mem::take(&mut remote.directory), &remote.trailer, rows)?;
                let keys = remote.keys.take().map(|(table, buckets)| (Taken::Read(Bytes::copy_from_slice(&table)), KeysAt::InStore(buckets)));
                let from = HeadFrom::Store(InStore { store: store.clone(), key: remote.key.clone(), blob_at: remote.blob_at, step, runtime: runtime.clone(), waited: Default::default() });
                Ok(Head { named: named.clone(), rows, meta: remote.meta.clone(), directory, keys, keys_of: remote.keys_of.clone(), from })
            }
        }
    }

    /// The directory of an index a merge can walk, of a file of `rows` rows.
    fn directory(meta: &serde_json::Value, directory: &[u8], trailer: &Trailer, rows: u64) -> Result<Directory> {
        let kind = meta["type"].as_str().unwrap_or_default();
        ensure!([SEG2_BLOB_TYPE, SEG3_BLOB_TYPE, SEG4_BLOB_TYPE].contains(&kind) && meta.get("compression-codec").is_none(), "an index of type {kind:?} cannot be merged");
        let directory = Directory::parse(directory, trailer)?;
        ensure!(u64::from(directory.n_rows) == rows, "an index of {} rows for a file of {rows}", directory.n_rows);
        Ok(directory)
    }
}

#[cfg(test)]
fn stored<'a>(blob: &'a [u8], span: &crate::seg2::Span) -> Result<&'a [u8]> {
    blob.get(span.offset as usize..span.offset as usize + span.len as usize).context("index: a section lies outside the index")
}

/// One row group of one source index, walked term by term.
struct Segment<'a> {
    /// The index it is of ([`Head::named`]).
    named: &'a str,
    from: Reads<'a>,
    version: u8,
    group: &'a Group,
    /// Rows of the merged file before this source's first.
    base: u32,
    next_block: usize,
    block: usize,
    terms: Option<Terms<Vec<u8>>>,
    /// The open block's shared postings, once a term has needed them, and
    /// its shared positions.
    shared: Option<Vec<u8>>,
    shared_positions: Option<Vec<u8>>,
    entry: Option<Entry>,
}

/// Positions at least this long, all told, go into a merged index as the
/// frames their sources stored; shorter ones are compressed again as one.
const CARRIED_POSITIONS_BYTES: u64 = 64 << 10;

/// Part of one term's positions, from one source or several in a row.
enum Piece<'a> {
    /// Short ones, as numbers: these bytes of [`Gathered::raw`].
    Raw(std::ops::Range<usize>),
    /// Long ones, as their source stores them: frames that decompress to
    /// `raw_len` bytes with this checksum.
    Stored { frames: Taken<'a>, raw_len: u32, crc: u32 },
}

/// One term's positions from every source that holds it, in the order of the
/// sources, which is the order of its rows.
#[derive(Default)]
struct Gathered<'a> {
    pieces: Vec<Piece<'a>>,
    raw: Vec<u8>,
    out: Vec<u8>,
}

impl<'a> Gathered<'a> {
    fn clear(&mut self) {
        self.pieces.clear();
        self.raw.clear();
        self.out.clear();
    }

    fn raw(&mut self, positions: &[u8]) {
        let start = self.raw.len();
        self.raw.extend_from_slice(positions);
        match self.pieces.last_mut() {
            Some(Piece::Raw(range)) => range.end = self.raw.len(),
            _ => self.pieces.push(Piece::Raw(start..self.raw.len())),
        }
    }

    fn stored(&mut self, frames: Taken<'a>, raw_len: u32, crc: u32) {
        self.pieces.push(Piece::Stored { frames, raw_len, crc });
    }

    /// The term's positions for the merged index. Nothing in a term's
    /// positions says which rows they are of, so one source's follow the
    /// last one's as they are: as numbers when they are short, and otherwise
    /// as the frames already stored, which is most of an index's bytes and
    /// none of the work. A frame carried over is not opened here; its
    /// checksum goes into the merged term's, so a reader still finds damage.
    ///
    /// More than an index holds of one word is refused here, as it always
    /// was, for a merge that comes so far. A merge of files does not. A
    /// word is added up here only where a source stores its positions on
    /// their own, and a row group's directory lists every such word with
    /// their length: what the sources' directories list of the word, and
    /// 512 bytes for each of their row groups, is never less than what is
    /// added up here, and the merge was refused for that before its work
    /// ([`past_positions`]). So this refusal says the word and nothing of
    /// a merge's files, no bound is reckoned from it, and whoever planned
    /// the merge takes it for a failure like any other.
    ///
    /// A word that no row group stores on its own has fewer than
    /// [`index::SEG3_LARGE_BYTES`] bytes in each: 511 bytes for each row
    /// group of a merge's sources at the most, which come to 4 GiB at more
    /// than 8.4 million row groups. Its positions are numbers here, and
    /// what writes the index refuses more of them than it holds.
    ///
    /// Part of each loop that calls it, as [`Segment::append_rows`] is.
    #[inline(always)]
    fn finish(&mut self, term: &[u8], builder: &mut Seg3Builder, carried_bytes: u64) -> Result<Positions<'_>> {
        if self.pieces.iter().all(|piece| matches!(piece, Piece::Raw(_))) {
            return Ok(Positions::Raw(&self.raw));
        }
        let total: u64 = self
            .pieces
            .iter()
            .map(|piece| match piece {
                Piece::Raw(range) => range.len() as u64,
                Piece::Stored { raw_len, .. } => u64::from(*raw_len),
            })
            .sum();
        let Ok(raw_len) = u32::try_from(total) else {
            return Err(PastPositions { word: String::from_utf8_lossy(term).into_owned(), positions: total, sources: 0, bytes: 0 }.into());
        };
        self.out.clear();
        if total < carried_bytes {
            for piece in &self.pieces {
                match piece {
                    Piece::Raw(range) => self.out.extend_from_slice(&self.raw[range.clone()]),
                    Piece::Stored { frames, raw_len, crc } => {
                        let raw = crate::seg2::unzstd(frames, *raw_len as usize).context("decompress a term's positions")?;
                        ensure!(raw.len() == *raw_len as usize && crc32fast::hash(&raw) == *crc, "a term's positions do not match their checksum");
                        self.out.extend_from_slice(&raw);
                    }
                }
            }
            return Ok(Positions::Raw(&self.out));
        }
        let mut crc = crc32fast::Hasher::new();
        for piece in &self.pieces {
            match piece {
                Piece::Raw(range) => {
                    let raw = &self.raw[range.clone()];
                    crc.update(raw);
                    self.out.extend_from_slice(&builder.frame(raw)?);
                }
                Piece::Stored { frames, raw_len, crc: theirs } => {
                    crc.combine(&crc32fast::Hasher::new_with_initial_len(*theirs, u64::from(*raw_len)));
                    self.out.extend_from_slice(frames);
                }
            }
        }
        Ok(Positions::Stored { frames: &self.out, raw_len, crc: crc.finalize() })
    }
}

impl<'a> Segment<'a> {
    /// What was being done where reading it failed.
    fn read(&self) -> String {
        format!("read the index {}", self.named)
    }

    /// Ask the store for what the term it is at has in the long sections,
    /// without waiting for it.
    fn want(&mut self, positions: bool) {
        let Some(entry) = &self.entry else { return };
        if let Place::Own { range, .. } = &entry.place {
            self.from.want(LONG_POSTINGS, range.clone());
        }
        if let (true, Some(PositionsPlace::Own { range, .. })) = (positions, &entry.positions) {
            self.from.want(LONG_POSITIONS, range.clone());
        }
    }

    /// Step to the next term. Leaves `entry` empty after the last.
    fn advance(&mut self) -> Result<()> {
        loop {
            if let Some(terms) = &mut self.terms {
                if let Some(entry) = terms.next()? {
                    self.entry = Some(entry);
                    return Ok(());
                }
            }
            self.entry = None;
            self.terms = None;
            let Some(block) = self.group.blocks.get(self.next_block) else { return Ok(()) };
            let raw = block.dict.open(&self.from.take(DICTIONARY, block.dict.range())?)?;
            self.terms = Some(Terms::new(raw, self.version, self.group, block)?);
            self.shared = None;
            self.shared_positions = None;
            self.block = self.next_block;
            self.next_block += 1;
        }
    }

    /// The term it is at.
    fn term(&self) -> Option<&[u8]> {
        self.entry.as_ref()?;
        self.terms.as_ref().map(Terms::term)
    }

    /// The rows of the term it is at, as ordinals in the merged file.
    #[cfg(test)]
    fn rows(&mut self, mut f: impl FnMut(u32)) -> Result<()> {
        let entry = self.entry.as_ref().context("index: no term to read")?;
        let (group, base) = (self.group, self.base);
        let block = &group.blocks[self.block];
        match &entry.place {
            Place::Shared(_) => {
                if self.shared.is_none() {
                    self.shared = Some(block.postings.open(&self.from.take(DICTIONARY, block.postings.range())?)?);
                }
                entry.for_each_row(group, self.shared.as_deref().unwrap_or_default(), |row| f(base + row))
            }
            Place::Own { range, .. } => {
                let bytes = self.from.take(LONG_POSTINGS, range.clone())?;
                entry.for_each_row(group, &bytes, |row| f(base + row))
            }
        }
    }

    /// Add the rows of the term it is at to `postings` as differences, the
    /// first from `last`: ordinals in the merged file. Returns how many.
    ///
    /// It is made part of each loop that takes the terms, the walk's and
    /// the heap's, and not called from them. With this,
    /// [`Segment::positions`] and [`Gathered::finish`] called, once each
    /// for a term, the index's part of a merge of two files of log records
    /// took 1 % longer: the walk had them within it while it was the one
    /// loop there was.
    #[inline(always)]
    fn append_rows(&mut self, postings: &mut Vec<u8>, last: &mut u32) -> Result<u32> {
        let entry = self.entry.as_ref().context("index: no term to read")?;
        let (group, base) = (self.group, self.base);
        let block = &group.blocks[self.block];
        let own;
        let rows = match &entry.place {
            Place::Shared(_) => {
                if self.shared.is_none() {
                    self.shared = Some(block.postings.open(&self.from.take(DICTIONARY, block.postings.range())?)?);
                }
                entry.open_rows(group, self.shared.as_deref().unwrap_or_default())?
            }
            Place::Own { range, .. } => {
                own = self.from.take(LONG_POSTINGS, range.clone())?;
                entry.open_rows(group, &own)?
            }
        };
        rows.append_differences(base, postings, last)?;
        Ok(rows.rows)
    }

    /// Add the positions of the term it is at to `into`. Part of each loop
    /// that calls it, as [`Segment::append_rows`] is.
    #[inline(always)]
    fn positions(&mut self, into: &mut Gathered<'a>) -> Result<()> {
        let entry = self.entry.as_ref().context("index: no term to read")?;
        let block = &self.group.blocks[self.block];
        match entry.positions.as_ref().context("index: a term without its positions")? {
            PositionsPlace::Shared(range) => {
                if self.shared_positions.is_none() {
                    self.shared_positions = Some(block.positions.open(&self.from.take(SHORT_POSITIONS, block.positions.range())?)?);
                }
                let shared = self.shared_positions.as_deref().unwrap_or_default();
                into.raw(shared.get(range.clone()).context("index: positions outside their block")?);
            }
            PositionsPlace::Own { range, raw_len, crc } => {
                let frames = self.from.take(LONG_POSITIONS, range.clone())?;
                into.stored(frames, *raw_len, *crc);
            }
        }
        Ok(())
    }
}

/// Merge index files, each given with the rows of its data file, into one
/// index over the rows of all of them in that order. Returns the index and
/// the number of terms it holds.
pub fn merge_indexes(sources: &[(&[u8], u64)]) -> Result<(Vec<u8>, u64)> {
    merge_indexes_carrying(sources, CARRIED_POSITIONS_BYTES)
}

/// [`merge_indexes`], carrying over as stored the positions that take
/// `carried_bytes` or more.
fn merge_indexes_carrying(sources: &[(&[u8], u64)], carried_bytes: u64) -> Result<(Vec<u8>, u64)> {
    let heads = sources.iter().map(|&(file, rows)| Head::of_file("given", file, rows)).collect::<Result<Vec<_>>>()?;
    merge_heads(&heads, carried_bytes)
}

/// The index of the rows of all of `heads` in that order, held whole, and
/// the number of terms it holds.
fn merge_heads(heads: &[Head<'_>], carried_bytes: u64) -> Result<(Vec<u8>, u64)> {
    let mut builder = Seg3Builder::new(total_rows(heads)?, with_positions(heads)?)?;
    merge_terms(heads, &mut builder, carried_bytes)?;
    builder.finish()
}

/// What an index holds of one word's positions, in bytes before
/// compression: a directory writes their length in 32 bits, and what reads
/// one takes it so ([`crate::seg2`]).
pub(crate) const POSITIONS_MOST: u64 = u32::MAX as u64;

/// A merge refused because the index of its file would hold more of one
/// word's positions than an index holds of one word ([`POSITIONS_MOST`]).
/// Nothing lets such a merge through as it is. Fewer sources do, and
/// whoever plans a table's merges holds them to fewer stored bytes for it
/// ([`PastPositions::bound`]).
///
/// It is refused before its work wherever its sources' directories were
/// looked at first ([`past_positions`]): before a row is read or anything
/// sent where the sources are in the store, and before their rows are put
/// together where they are at hand.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PastPositions {
    /// The word, as an index holds it.
    pub(crate) word: String,
    /// The bytes its positions would come to, at the most.
    pub(crate) positions: u64,
    /// The merge's sources and the stored bytes of their data files: zero
    /// where it was refused at the gathering of the word, which knows
    /// neither.
    pub(crate) sources: usize,
    pub(crate) bytes: u64,
}

impl std::fmt::Display for PastPositions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "the positions of one term take more than four gigabytes: {:?} would have {} bytes of them in the index of one file, which holds {POSITIONS_MOST} of one word", self.word, self.positions)?;
        if self.sources > 0 {
            write!(f, " (a merge of {} files of {} bytes stored)", self.sources, self.bytes)?;
        }
        Ok(())
    }
}

impl std::error::Error for PastPositions {}

impl PastPositions {
    /// The stored bytes the sources of one merged file may come to for
    /// this word's positions to fit: this merge's, by the part of the
    /// word's positions that an index holds, less an eighth, since the
    /// files of a table do not all hold a word alike. It is fewer than
    /// this merge's own wherever that is more than a byte, so a merge
    /// planned within it is another merge; and a byte at the least, since
    /// zero is no bound ([`Policy::max_file_bytes`]). Nothing where the
    /// merge's bytes are not known.
    pub(crate) fn bound(&self) -> Option<u64> {
        if self.bytes == 0 {
            return None;
        }
        let fits = u128::from(self.bytes) * u128::from(POSITIONS_MOST) / u128::from(self.positions.max(1));
        Some(u64::try_from(fits - fits / 8).unwrap_or(u64::MAX).max(1))
    }
}

/// The word that would have the most positions in the one index made of
/// `directories`' indexes, and the bytes they would come to at the most,
/// where that is more than `most`; nothing where every word is within it.
///
/// A directory lists each term whose positions are stored on their own,
/// with their length before compression ([`crate::seg2::SECTION_OWN`]), and
/// positions are stored on their own from [`index::SEG3_LARGE_BYTES`]: of a
/// word a row group does not list so, it holds fewer bytes than that. A
/// merged term's positions are its sources', one after another. So no word
/// of the merged index has more than what is listed of it, and that many
/// bytes for each row group: known from the directories, which a merge has
/// before it reads anything else.
///
/// No word has more than the longest of each row group together either,
/// and in any merge but one of very long rows that is within the bound:
/// the words are then not looked at one by one.
///
/// Nothing is said where no row group lists a word: no word can then be
/// named, and it would take the row groups of millions of sources to hold
/// so much of one. A merge that came so far is refused where it gathers
/// the word ([`Gathered::finish`]).
fn past_positions<'a>(directories: impl Iterator<Item = &'a Directory> + Clone, most: u64) -> Option<(String, u64)> {
    fn own<'g>(group: &'g Group) -> impl Iterator<Item = (&'g [u8], u64)> + 'g {
        group.own.iter().flatten().filter_map(|term| match &term.entry.positions {
            Some(PositionsPlace::Own { raw_len, .. }) => Some((&*term.term, u64::from(*raw_len))),
            _ => None,
        })
    }
    let groups = || directories.clone().flat_map(|directory| &directory.groups);
    let unlisted = groups().count() as u64 * u64::from(index::SEG3_LARGE_BYTES);
    let longest: u64 = groups().map(|group| own(group).map(|(_, bytes)| bytes).max().unwrap_or(0)).sum();
    if longest.saturating_add(unlisted) <= most {
        return None;
    }
    let mut sums: std::collections::HashMap<&[u8], u64> = std::collections::HashMap::new();
    for group in groups() {
        for (term, bytes) in own(group) {
            *sums.entry(term).or_default() += bytes;
        }
    }
    // Of two words alike, the first in byte order: the same word whatever
    // order the map gives them in.
    let (term, bytes) = sums.into_iter().max_by(|a, b| a.1.cmp(&b.1).then_with(|| b.0.cmp(a.0)))?;
    let bytes = bytes.saturating_add(unlisted);
    (bytes > most).then(|| (String::from_utf8_lossy(term).into_owned(), bytes))
}

/// Refuse a merge of the indexes `directories` are of where one word's
/// positions would be more than `most` in the index it makes
/// ([`PastPositions`]); `sources` and `bytes` are what the merge's sources
/// come to.
fn refuse_past<'a>(directories: impl Iterator<Item = &'a Directory> + Clone, most: u64, sources: usize, bytes: u64) -> Result<()> {
    match past_positions(directories, most) {
        Some((word, positions)) => Err(PastPositions { word, positions, sources, bytes }.into()),
        None => Ok(()),
    }
}

/// `err`, and where a merge was refused for one word's positions, what to
/// give the command for it: nothing here holds a table's merges to fewer
/// bytes from one run to the next, as a server and a compactor do for
/// themselves.
fn with_bound(err: anyhow::Error) -> anyhow::Error {
    match err.downcast_ref::<PastPositions>().and_then(PastPositions::bound) {
        Some(bound) => {
            let gib = bound as f64 / (1u64 << 30) as f64;
            err.context(format!("a merge was refused, and nothing was put in the table by it. Run this again with `--max-file-gib {gib}` ({bound} bytes): the merged files then have sources of no more stored bytes than that. It is reckoned from this merge, by the part of the word's positions that an index holds and less an eighth, so a merge of files that carry more of the word for a stored byte is refused in its turn, with a lower figure to give"))
        }
        None => err,
    }
}

/// The rows a merged index is over.
fn total_rows(heads: &[Head<'_>]) -> Result<u32> {
    u32::try_from(heads.iter().map(|head| head.rows).sum::<u64>()).context("a merged file holds more rows than an index can number")
}

/// Whether a merged index keeps positions: when every source has them.
/// Sources that differ also differ in which words are terms, and do not
/// make one index.
fn with_positions(heads: &[Head<'_>]) -> Result<bool> {
    let positions = heads.iter().all(|head| head.directory.positions());
    ensure!(positions || heads.iter().all(|head| !head.directory.positions()), "indexes with and without positions cannot be merged");
    Ok(positions)
}

/// The row groups of every one of `heads`, each at its first term, in the
/// order of their rows, and whether any of them is read from the store.
fn segments_of<'a>(heads: &'a [Head<'a>]) -> Result<(Vec<Segment<'a>>, bool)> {
    let mut segments: Vec<Segment<'a>> = Vec::new();
    let mut base = 0u32;
    for head in heads {
        for group in &head.directory.groups {
            let from = match &head.from {
                HeadFrom::Whole(blob) => Reads::Whole(*blob),
                // An index in siglake 0.5's layout has its sections otherwise.
                HeadFrom::Store(of) => {
                    ensure!(head.directory.version >= 3, "an index of version {} is merged whole", head.directory.version);
                    Reads::Store(of, Box::new(sections_of(group).map(|section| Forward::new(of.blob_at + section.start..of.blob_at + section.end, of.step))))
                }
            };
            segments.push(Segment { named: &head.named, from, version: head.directory.version, group, base, next_block: 0, block: 0, terms: None, shared: None, shared_positions: None, entry: None });
        }
        base += head.rows as u32;
    }
    // Every source's sections are asked for before the first is waited for.
    let in_store = heads.iter().any(|head| matches!(head.from, HeadFrom::Store(_)));
    for segment in &mut segments {
        segment.from.begin();
    }
    for segment in &mut segments {
        segment.advance().with_context(|| segment.read())?;
    }
    Ok((segments, in_store))
}

/// The term a row group is at, as far as a number tells it: its first
/// sixteen bytes as a number in the order of the bytes, a shorter term's
/// filled up with zero bytes, and its length. Of two terms the lesser
/// never has the greater number, and where the numbers are alike and one
/// of the terms is of sixteen bytes or fewer, it has the lesser length:
/// the shorter is then the beginning of the other, which goes on in zero
/// bytes for as far as the number tells. Only terms longer than sixteen
/// bytes that begin alike are read to be told apart: so it is for a heap
/// in order, and its look at every row group ([`ByTerm::least_walked`])
/// goes by no number and reads each term whole.
///
/// What the number tells goes by what a table's terms begin with. Two
/// words are told apart by their first sixteen bytes. The value of a
/// column begins with a zero byte, the column's name and another, and the
/// number tells what is left of its sixteen bytes after those. An
/// attribute begins with the byte of one, its map's name and a zero byte,
/// which are sixteen bytes for `log_attributes` and more for every other
/// map an index knows of: no number tells one attribute of a map from
/// another, and each look at two of them reads both.
///
/// A row group past its last term has the greatest number and the
/// greatest length, which no term has: sixteen bytes of 0xff have that
/// number with their own length, and against a longer term of such bytes
/// the row group itself is looked at, which is at none.
fn number_of(segment: &Segment<'_>) -> (u128, u32) {
    match segment.term() {
        Some(term) => {
            let first = match term.first_chunk::<16>() {
                Some(first) => *first,
                None => {
                    let mut first = [0u8; 16];
                    first[..term.len()].copy_from_slice(term);
                    first
                }
            };
            (u128::from_be_bytes(first), term.len().min(u32::MAX as usize - 1) as u32)
        }
        None => (u128::MAX, u32::MAX),
    }
}

/// The row groups of a merge by the term each is at: a heap of their
/// places in the walk, one that is at the least term at its top.
///
/// A row group at the least term has above it in the heap only row groups
/// at that term. So those at the least term hang together from the top,
/// and are found from there without a look at any other but the first
/// below each. They then step to their next terms and are put back, from
/// the lowest of them up. A term that few row groups hold costs by the
/// heap's depth, where a walk of every row group for every term costs by
/// their number: a merge of many small files has mostly such terms. And
/// the heap tells words apart by a number kept for each row group
/// ([`number_of`]), where the walk reads two terms for each look; two
/// attributes of one map it reads as the walk does, and two values of one
/// column wherever the number does not reach to where they differ.
///
/// A term that every row group holds costs the heap more than the walk:
/// each of them is found, numbered again and put back. So where three in
/// four or more of the row groups that were not past their last term held
/// a term and the one before it, the next is looked for in every row
/// group as the walk does: in those past their last term as in the
/// others, and by the terms themselves, read whole. The heap and the
/// numbers are left as they were, out of order, until a term comes that
/// fewer than three in four hold; every row group is then numbered again
/// and the heap put in order whole. The row groups past their last term
/// are not counted, so what is left of a merge once one row group alone
/// has terms is found so: of seven row groups of one term and an eighth
/// of twenty-six, all eight are looked at for twenty-four terms.
struct ByTerm {
    /// The row groups' places in the walk, which are in the order of
    /// their rows: a heap by [`ByTerm::before`].
    heap: Vec<usize>,
    /// The term each row group is at, by its place, as [`number_of`]
    /// tells it.
    numbers: Vec<(u128, u32)>,
    /// Where in the heap the row groups at the least term are, from the
    /// top down.
    at: Vec<usize>,
    /// Their places, in the order of their rows.
    those: Vec<usize>,
    /// A bit for the place of each of them, while some of the row groups
    /// are put in that order.
    marked: Vec<u64>,
    /// The row groups that were not past their last term when the term
    /// was looked for.
    live: usize,
    /// How many terms on end three in four or more of those have held.
    close: u32,
    /// The next term is looked for in every row group: the heap is out of
    /// order.
    walking: bool,
}

impl ByTerm {
    fn of(segments: &[Segment<'_>]) -> ByTerm {
        let all = segments.len();
        let mut by_term = ByTerm { heap: (0..all).collect(), numbers: vec![(0, 0); all], at: (0..all).collect(), those: (0..all).collect(), marked: vec![0; all.div_ceil(64)], live: all, close: 0, walking: false };
        by_term.put_back(segments);
        by_term
    }

    /// Whether the row group at place `a` is at a term before the one the
    /// row group at `b` is at. One that is past its last term is at none,
    /// and comes after all that are at one.
    #[inline]
    fn before(&self, segments: &[Segment<'_>], a: usize, b: usize) -> bool {
        let ((first, length), (other, others)) = (self.numbers[a], self.numbers[b]);
        if first != other {
            return first < other;
        }
        if length <= 16 || others <= 16 {
            return length < others;
        }
        match (segments[a].term(), segments[b].term()) {
            (Some(a), Some(b)) => a < b,
            (a, b) => a.is_some() && b.is_none(),
        }
    }

    /// Whether the row groups at places `a` and `b` are at the same term.
    #[inline]
    fn same(&self, segments: &[Segment<'_>], a: usize, b: usize) -> bool {
        self.numbers[a] == self.numbers[b] && (self.numbers[a].1 <= 16 || segments[a].term() == segments[b].term())
    }

    /// The least term any row group is at, into `term`, and the places of
    /// the row groups that are at it into `those`, in the order of their
    /// rows. False once every row group is past its last term.
    fn least(&mut self, segments: &[Segment<'_>], term: &mut Vec<u8>) -> bool {
        if self.walking {
            return self.least_walked(segments, term);
        }
        let Some(&top) = self.heap.first() else { return false };
        let Some(least) = segments[top].term() else { return false };
        term.clear();
        term.extend_from_slice(least);
        self.at.clear();
        self.at.push(0);
        let mut next = 0;
        while let Some(&at) = self.at.get(next) {
            next += 1;
            for below in [2 * at + 1, 2 * at + 2] {
                if self.heap.get(below).is_some_and(|&place| self.same(segments, place, top)) {
                    self.at.push(below);
                }
            }
        }
        self.those.clear();
        if self.at.len() == 1 {
            // One row group alone, as most terms of many small files are.
            self.those.push(top);
        } else {
            // The heap has them in no order of their places; a bit for
            // each does.
            let (mut low, mut high) = (usize::MAX, 0usize);
            for &at in &self.at {
                let place = self.heap[at];
                self.marked[place / 64] |= 1 << (place % 64);
                (low, high) = (low.min(place / 64), high.max(place / 64));
            }
            for word in low..=high {
                let mut bits = std::mem::take(&mut self.marked[word]);
                while bits != 0 {
                    self.those.push(word * 64 + bits.trailing_zeros() as usize);
                    bits &= bits - 1;
                }
            }
        }
        true
    }

    /// The same by one look at every row group, those past their last
    /// term among them: the least term any of them is at so far, and the
    /// places of those at it as they come, begun again at each lesser
    /// term. The terms are read whole and no number is; the row groups
    /// that are at a term are counted.
    fn least_walked(&mut self, segments: &[Segment<'_>], term: &mut Vec<u8>) -> bool {
        let mut least: Option<&[u8]> = None;
        self.live = 0;
        self.those.clear();
        for (place, segment) in segments.iter().enumerate() {
            let Some(at) = segment.term() else { continue };
            self.live += 1;
            match least.map(|least| at.cmp(least)) {
                Some(std::cmp::Ordering::Greater) => {}
                Some(std::cmp::Ordering::Equal) => self.those.push(place),
                _ => {
                    least = Some(at);
                    self.those.clear();
                    self.those.push(place);
                }
            }
        }
        let Some(least) = least else { return false };
        term.clear();
        term.extend_from_slice(least);
        true
    }

    /// The row groups [`ByTerm::least`] found have stepped on. Whether as
    /// many hold the next term is not known: that so many held this one
    /// and the one before it is what there is to go by.
    fn settle(&mut self, segments: &[Segment<'_>]) {
        let close = self.those.len() * 4 >= self.live * 3;
        self.close = if close { self.close.saturating_add(1) } else { 0 };
        if self.close >= 2 {
            self.walking = true;
            return;
        }
        if self.walking {
            // Any row group may have stepped on since the heap was in
            // order: all of them are numbered and put back.
            self.walking = false;
            self.those.clear();
            self.those.extend(0..segments.len());
            self.at.clear();
            self.at.extend(0..segments.len());
            self.live = segments.len();
        }
        self.put_back(segments);
    }

    /// Number again the row groups of `those`, which have stepped on,
    /// and put the heap in order from each place of `at` down: from the
    /// lowest of them up, so that what hangs from a row group is in order
    /// before it is let down into it.
    fn put_back(&mut self, segments: &[Segment<'_>]) {
        for &place in &self.those {
            self.numbers[place] = number_of(&segments[place]);
            self.live -= usize::from(self.numbers[place].1 == u32::MAX);
        }
        for found in (0..self.at.len()).rev() {
            let (mut at, moved) = (self.at[found], self.heap[self.at[found]]);
            loop {
                let mut below = 2 * at + 1;
                if below >= self.heap.len() {
                    break;
                }
                if below + 1 < self.heap.len() && self.before(segments, self.heap[below + 1], self.heap[below]) {
                    below += 1;
                }
                if !self.before(segments, self.heap[below], moved) {
                    break;
                }
                self.heap[at] = self.heap[below];
                at = below;
            }
            self.heap[at] = moved;
        }
    }
}

/// A merge of fewer row groups than this walks every one of them for every
/// term, as every merge did before the heap: with two row groups the walk
/// is three looks at each for a term, which the heap's keeping does not
/// come under. Measured on a worker's files of log records of two kinds,
/// the index's part of a merge alone: for two files the heap took about 2
/// to 3 % longer than the walk, for four within 1 % of it, and from eight
/// up less: a few per cent for eight, a sixth to a quarter for 32.
const HEAP_FROM: usize = 8;

/// Whether a merge of so many row groups walks them for every term.
fn walked(row_groups: usize) -> bool {
    row_groups < HEAP_FROM
}

/// Take the terms of every one of `heads` in order and add each to
/// `builder` with its rows in all of them, the sources' rows one after
/// another: from a heap of the row groups ([`ByTerm`]), or where they are
/// few by a walk of each for every term ([`walked`]). Both make the same
/// index and ask the same of the store in the same order.
fn merge_terms<'a>(heads: &'a [Head<'a>], builder: &mut Seg3Builder, carried_bytes: u64) -> Result<()> {
    let positions = with_positions(heads)?;
    let (segments, in_store) = segments_of(heads)?;
    match walked(segments.len()) {
        true => terms_by_walk(segments, in_store, positions, builder, carried_bytes),
        false => terms_by_heap(segments, in_store, positions, builder, carried_bytes),
    }
}

/// Each term in order with its rows in every one of `segments` that has
/// it: the next term is the least any row group is at, from a heap.
fn terms_by_heap<'a>(mut segments: Vec<Segment<'a>>, in_store: bool, positions: bool, builder: &mut Seg3Builder, carried_bytes: u64) -> Result<()> {
    let mut by_term = ByTerm::of(&segments);
    let mut gathered = Gathered::default();
    let (mut term, mut postings): (Vec<u8>, Vec<u8>) = (Vec::new(), Vec::new());
    while by_term.least(&segments, &mut term) {
        // Its rows in each source that has it. Sources are in row order, so
        // one source's rows follow the last one's.
        postings.clear();
        gathered.clear();
        if in_store {
            // What is long is asked of every source that has the term
            // before any of it is waited for.
            for &place in &by_term.those {
                segments[place].want(positions);
            }
        }
        let (mut count, mut last) = (0u32, 0u32);
        for &place in &by_term.those {
            let segment = &mut segments[place];
            let mut take = || -> Result<()> {
                count += segment.append_rows(&mut postings, &mut last)?;
                if positions {
                    segment.positions(&mut gathered)?;
                }
                segment.advance()
            };
            take().with_context(|| segment.read())?;
        }
        by_term.settle(&segments);
        let held = if positions { Some(gathered.finish(&term, builder, carried_bytes)?) } else { None };
        builder.term(&term, count, &postings, held)?;
    }
    Ok(())
}

/// The same by a walk: the least term found by a look at every row group,
/// and every row group looked at twice more, for what is asked of the
/// store and for what is gathered. As every merge was made before the
/// heap, and what the heap makes is held to in the tests.
fn terms_by_walk<'a>(mut segments: Vec<Segment<'a>>, in_store: bool, positions: bool, builder: &mut Seg3Builder, carried_bytes: u64) -> Result<()> {
    let mut gathered = Gathered::default();
    let (mut term, mut postings): (Vec<u8>, Vec<u8>) = (Vec::new(), Vec::new());
    loop {
        // The least term any source is at.
        let mut least: Option<&[u8]> = None;
        for segment in &segments {
            if let Some(at) = segment.term() {
                if least.is_none_or(|least| at < least) {
                    least = Some(at);
                }
            }
        }
        let Some(least) = least else { break };
        term.clear();
        term.extend_from_slice(least);
        // Its rows in each source that has it. Sources are in row order, so
        // one source's rows follow the last one's.
        postings.clear();
        gathered.clear();
        if in_store {
            // What is long is asked of every source that has the term
            // before any of it is waited for.
            for segment in &mut segments {
                if segment.term() == Some(term.as_slice()) {
                    segment.want(positions);
                }
            }
        }
        let (mut count, mut last) = (0u32, 0u32);
        for segment in &mut segments {
            if segment.term() != Some(term.as_slice()) {
                continue;
            }
            let mut take = || -> Result<()> {
                count += segment.append_rows(&mut postings, &mut last)?;
                if positions {
                    segment.positions(&mut gathered)?;
                }
                segment.advance()
            };
            take().with_context(|| segment.read())?;
        }
        let held = if positions { Some(gathered.finish(&term, builder, carried_bytes)?) } else { None };
        builder.term(&term, count, &postings, held)?;
    }
    Ok(())
}

/// A writer that takes nothing more once `stopped` is set: what the index
/// of a merge is written through, so that a merge whose rows stop it to be
/// made again ([`WantsCopy`]) does not merge and send the rest of an index
/// that is thrown away. Nor does one that has been let go of.
struct Stopping<W> {
    to: W,
    stopped: Arc<std::sync::atomic::AtomicBool>,
}

impl<W: Write> Stopping<W> {
    fn check(&self) -> std::io::Result<()> {
        match self.stopped.load(std::sync::atomic::Ordering::Relaxed) {
            true => Err(std::io::Error::other("the merge is being made again")),
            false => goes_on().map_err(std::io::Error::other),
        }
    }
}

impl<W: Write> Write for Stopping<W> {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        self.check()?;
        self.to.write(data)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.check()?;
        self.to.flush()
    }
}

/// A [`PartSink`] that hands on what is left when it is flushed: for a
/// writer that flushes once, when all is written.
struct Ending(PartSink);

impl Write for Ending {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        self.0.write(data)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.0.finish()
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use arrow::array::{AsArray, RecordBatch, StringArray};
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    use super::*;
    use crate::batch::{col, LogBatchBuilder};
    use crate::index::{IndexSet, Scratch};
    use crate::parquet_out::{encode, sort_by_time, writer_properties, ParquetOptions};

    fn batch(first: usize, rows: usize) -> RecordBatch {
        typed_batch(first, rows, 0, 0)
    }

    /// The same rows, every `numbers`th with a whole number among its own
    /// attributes and every `truths`th with a boolean: none where nought.
    fn typed_batch(first: usize, rows: usize, numbers: usize, truths: usize) -> RecordBatch {
        let mut b = LogBatchBuilder::new();
        for i in first..first + rows {
            if numbers > 0 && i % numbers == 0 {
                b.log_typed.ints.push(b"http.status", 200 + (i % 3) as i64);
            }
            if truths > 0 && i % truths == 0 {
                b.log_typed.bools.push(b"cached", i % 2 == 0);
            }
            b.log_typed.end_row();
            // Times of the sources overlap, as files of several workers do.
            b.push_timestamp(1_700_000_000_000_000_000 + (i as i64 % 700) * 250_000_000);
            b.observed_ns.push(0);
            b.trace_id.push(&[(i % 250) as u8 + 1; 16]);
            b.span_id.push(&[]);
            b.flags.push(0);
            b.sev_text.push(if i % 9 == 0 { b"ERROR" } else { b"INFO" });
            b.sev_num.push(if i % 9 == 0 { 17 } else { 9 });
            b.service.push(format!("svc-{}", i % 3).as_bytes());
            b.body.push(format!("request {i:06} from host-{:03} took {}ms: Status_{} worker{} token{:06x}", i % 97, i * 7 % 1000, i % 5, i % 13, i.wrapping_mul(2_654_435_761) & 0xff_ffff).as_bytes());
            b.res_schema_url.push(b"");
            b.res_attrs.keys().push(b"host.name");
            b.res_attrs.values().push(format!("host-{}", i % 4).as_bytes());
            b.res_attrs.end_row();
            b.scope_schema_url.push(b"");
            b.scope_name.push(b"");
            b.scope_version.push(b"");
            b.scope_attrs.end_row();
            b.log_attrs.end_row();
            b.event_name.push(b"");
        }
        sort_by_time(&b.finish().0).unwrap()
    }

    /// A data file and its index as a worker writes them.
    fn source(batch: &RecordBatch, index: &str) -> Source {
        source_of_groups(batch, index, 1 << 20)
    }

    /// The same, in row groups of `row_group_rows`.
    fn source_of_groups(batch: &RecordBatch, index: &str, row_group_rows: usize) -> Source {
        source_as(batch, index, row_group_rows, true)
    }

    /// The same, as a writer writes it that keeps a copy of the short
    /// attributes where long ones are most, or as one that keeps none.
    fn source_as(batch: &RecordBatch, index: &str, row_group_rows: usize, copies: bool) -> Source {
        source_of_shape(batch, Shape::Otel, index, row_group_rows, copies)
    }

    /// The same, of spans or data points or log records.
    fn source_of_shape(batch: &RecordBatch, shape: Shape, index: &str, row_group_rows: usize, copies: bool) -> Source {
        let set: IndexSet = index.parse().unwrap();
        let built = index::build(batch, shape, &set, row_group_rows, &mut Scratch::default()).unwrap();
        let props = writer_properties(&ParquetOptions { row_group_rows, ..ParquetOptions::default() }, shape).unwrap();
        let file = crate::parquet_out::encode_as(batch, &props, 0, built.footer, copies).unwrap();
        let ts = batch.column_by_name(col::TIMESTAMP_NS).unwrap().as_primitive::<arrow::datatypes::Int64Type>().values().to_vec();
        Source {
            file: LiveFile {
                path: "data/source.parquet".to_string(),
                rows: batch.num_rows() as u64,
                size: file.bytes.len() as u64,
                min_ts_ns: *ts.iter().min().unwrap(),
                max_ts_ns: *ts.iter().max().unwrap(),
                sorted: true,
                day: None,
                index: None,
            },
            data: file.bytes,
            index: built.sidecar,
        }
    }

    fn bodies(batches: &[RecordBatch]) -> Vec<String> {
        batches.iter().flat_map(|b| b.column_by_name(col::BODY).unwrap().as_string::<i32>().iter().map(|v| v.unwrap().to_string()).collect::<Vec<_>>()).collect()
    }

    /// Every term of an index with the rows holding it.
    fn terms_of(file: &[u8]) -> BTreeMap<String, Vec<u32>> {
        let (_, blob) = index::puffin_blob(file).unwrap();
        let trailer = Trailer::parse(blob).unwrap();
        let directory = Directory::parse(&blob[trailer.dir_offset as usize..(trailer.dir_offset + trailer.dir_len) as usize], &trailer).unwrap();
        let mut out: BTreeMap<String, Vec<u32>> = BTreeMap::new();
        for group in &directory.groups {
            let mut segment = Segment { named: "", from: Reads::Whole(blob), version: directory.version, group, base: 0, next_block: 0, block: 0, terms: None, shared: None, shared_positions: None, entry: None };
            segment.advance().unwrap();
            while let Some(term) = segment.term().map(|t| String::from_utf8(t.to_vec()).unwrap()) {
                // The directory lists the terms stored on their own and
                // those in enough of the rows, as their dictionary blocks
                // have them, and no others.
                let entry = segment.entry.clone().unwrap();
                let apart = matches!(entry.place, crate::seg2::Place::Own { .. }) || matches!(entry.positions, Some(PositionsPlace::Own { .. }));
                let listed = apart || index::listed_for_rows(term.as_bytes(), entry.rows, group.n_rows);
                assert_eq!(group.own_entry(term.as_bytes()), (listed && directory.version >= 3).then_some(entry), "{term}");
                // An attribute's rows are among its block's.
                assert!(!apart || term.as_bytes()[0] != index::ATTRIBUTE_BYTE, "{term}");
                let rows = out.entry(term).or_default();
                segment.rows(|row| rows.push(row)).unwrap();
                segment.advance().unwrap();
            }
        }
        out
    }

    /// Every term of an index that keeps positions, with its positions in
    /// each row holding it.
    fn positions_of(file: &[u8]) -> BTreeMap<String, Vec<(u32, Vec<u32>)>> {
        let (_, blob) = index::puffin_blob(file).unwrap();
        let trailer = Trailer::parse(blob).unwrap();
        let directory = Directory::parse(&blob[trailer.dir_offset as usize..(trailer.dir_offset + trailer.dir_len) as usize], &trailer).unwrap();
        assert!(directory.positions());
        let mut out: BTreeMap<String, Vec<(u32, Vec<u32>)>> = BTreeMap::new();
        for group in &directory.groups {
            let mut segment = Segment { named: "", from: Reads::Whole(blob), version: directory.version, group, base: 0, next_block: 0, block: 0, terms: None, shared: None, shared_positions: None, entry: None };
            segment.advance().unwrap();
            while let Some(term) = segment.term().map(|t| String::from_utf8(t.to_vec()).unwrap()) {
                let mut rows = Vec::new();
                segment.rows(|row| rows.push(row)).unwrap();
                let block = &group.blocks[segment.block];
                let place = segment.entry.as_ref().unwrap().positions.clone().unwrap();
                let raw = match &place {
                    PositionsPlace::Shared(_) => place.open(&block.positions.open(stored(blob, &block.positions).unwrap()).unwrap()).unwrap().into_owned(),
                    PositionsPlace::Own { range, .. } => place.open(&blob[range.start as usize..range.end as usize]).unwrap().into_owned(),
                };
                let mut walk = crate::seg2::RowPositions::new(&raw);
                let held = out.entry(term).or_default();
                for row in rows {
                    let mut positions = Vec::new();
                    walk.row(|position| positions.push(position)).unwrap();
                    held.push((row, positions));
                }
                assert!(walk.finished());
                segment.advance().unwrap();
            }
        }
        out
    }

    #[test]
    fn merged_indexes_keep_where_each_word_stands() {
        let batches = [batch(0, 9000), batch(9000, 300), batch(9300, 6000)];
        let sources: Vec<Source> = batches.iter().map(|b| source(b, "time-buckets,group-counts,seg3,positions")).collect();
        let expected = bodies(&batches);
        // What the rows themselves say: each word of a row, however short,
        // counted from the row's first.
        let mut wanted: BTreeMap<String, Vec<(u32, Vec<u32>)>> = BTreeMap::new();
        for (row, body) in expected.iter().enumerate() {
            for (position, word) in body.split(|c: char| !c.is_ascii_alphanumeric()).filter(|w| !w.is_empty()).enumerate() {
                let held = wanted.entry(word.to_ascii_lowercase()).or_default();
                match held.last_mut() {
                    Some((last, positions)) if *last == row as u32 => positions.push(position as u32),
                    _ => held.push((row as u32, vec![position as u32])),
                }
            }
        }
        assert!(wanted.contains_key("7ms") && wanted.contains_key("0") && wanted["request"].len() == 15_300);
        let indexes: Vec<(&[u8], u64)> = sources.iter().map(|s| (s.index.as_deref().unwrap(), s.file.rows)).collect();
        // Long positions carried over as their sources stored them, at the
        // size the merger does it and for every term stored on its own; and
        // none carried, every term's compressed again.
        for carried_bytes in [CARRIED_POSITIONS_BYTES, 0, u64::MAX] {
            let (blob, terms) = merge_indexes_carrying(&indexes, carried_bytes).unwrap();
            assert_eq!(Trailer::parse(&blob).unwrap().version, 4);
            // The bytes of the merged index as a merger makes it: what they
            // were while the writer kept a dictionary block's place in 32
            // bits. A place of 64 writes the same index wherever the
            // dictionary is under 4 GiB. They are the bytes of everything
            // that makes them as well, and this fails for no fault of a
            // merge where one of those changes: the compressor (libzstd),
            // this test's rows, what cuts a text into words, one of the
            // writer's `SEG3_*` constants, or `SIGLAKE_LIST_SHARE` set where
            // the tests run. Then look at what changed in what makes the
            // bytes, and where that accounts for it take the length and
            // the checksum anew.
            if carried_bytes == CARRIED_POSITIONS_BYTES {
                assert_eq!((blob.len(), crc32fast::hash(&blob)), (118_568, 2_026_866_522), "the bytes of a merged index");
            }
            let file = index::puffin_file(SEG4_BLOB_TYPE, 10, &blob, None, &[]).unwrap();
            let found = positions_of(&file);
            assert_eq!(found.len() as u64, terms);
            assert!(found == wanted, "carrying positions of {carried_bytes} bytes or more");
        }
        // The same as indexing all the rows at once, and what `build` names it.
        let whole = index::seg4_index(&StringArray::from(expected.clone()), 1 << 20, index::SEG3_BLOCK_BYTES).unwrap();
        assert!(positions_of(&index::puffin_file(SEG4_BLOB_TYPE, 10, &whole, None, &[]).unwrap()) == wanted);
        let built = build(&sources, Shape::Otel).unwrap();
        let (file, _) = built.index.unwrap();
        let (meta, _) = index::puffin_blob(&file).unwrap();
        assert_eq!((meta["type"].as_str(), meta["properties"]["format"].as_str()), (Some(SEG4_BLOB_TYPE), Some("seg4")));
        assert!(positions_of(&file) == wanted);

        // An index with positions and one without do not make one index.
        let plain = source(&batches[1], "time-buckets,group-counts,seg3");
        let mixed = [indexes[0], (plain.index.as_deref().unwrap(), plain.file.rows)];
        assert!(merge_indexes(&mixed).is_err());
    }

    #[test]
    fn an_index_of_spans_holds_the_words_of_their_names_and_the_values_of_their_columns() {
        let batch = crate::spangen::generated(3_000, 5);
        let set: IndexSet = "time-buckets,group-counts,seg3,positions,fields,minutes".parse().unwrap();
        let built = index::build(&batch, Shape::Traces, &set, 1 << 20, &mut Scratch::default()).unwrap();
        // Counted by service, by name and by host, as log records are by
        // service, severity and host.
        let summary = built.summary.as_ref().expect("the file's counts");
        assert_eq!(summary.rows, batch.num_rows() as u64);
        for column in [col::SERVICE_NAME, crate::spans::col::SPAN_NAME, index::HOST_ATTRIBUTE] {
            assert_eq!(summary.groups[column].values().flat_map(|hour| hour.values.values()).sum::<u64>(), summary.rows, "{column}");
        }
        assert_eq!(index::indexed_fields(Shape::Traces, true, true, index::Attributes::None), [col::SCOPE_NAME, col::SERVICE_NAME, crate::spans::col::SPAN_NAME, index::MINUTE_FIELD]);
        let terms = terms_of(built.sidecar.as_deref().expect("an index file"));
        // The rows of every value of the three columns.
        for column in index::SPAN_FIELD_COLUMNS {
            let values = batch.column_by_name(column).unwrap().as_string::<i32>();
            let mut wanted: BTreeMap<String, Vec<u32>> = BTreeMap::new();
            for (row, value) in values.iter().enumerate() {
                wanted.entry(String::from_utf8(index::field_term(column, value.unwrap().as_bytes())).unwrap()).or_default().push(row as u32);
            }
            assert!(wanted.len() >= 3, "{column}");
            for (term, rows) in &wanted {
                assert_eq!(terms.get(term), Some(rows), "{column} {term:?}");
            }
        }
        // And the words of the names: every span a server made has a route
        // under /api.
        let kinds = batch.column_by_name(crate::spans::col::SPAN_KIND).unwrap().as_primitive::<arrow::datatypes::Int32Type>();
        let served: Vec<u32> = (0..batch.num_rows() as u32).filter(|&row| kinds.value(row as usize) == 2).collect();
        assert!(served.len() > 500);
        assert_eq!(terms.get("api"), Some(&served));
        // A span has no severity.
        assert!(!terms.keys().any(|term| term.as_bytes().starts_with(&index::field_prefix(index::SEVERITY_FIELD))));
    }

    #[test]
    fn the_rows_of_each_trace_are_listed_and_stay_listed_through_a_merge() {
        use crate::keys::{Found, KeyTable};
        let batches = [crate::spangen::generated(3_000, 5), crate::spangen::generated(2_000, 6), crate::spangen::generated(400, 7)];
        let source = |batch: &RecordBatch, index: &str| {
            let set: IndexSet = index.parse().unwrap();
            let built = index::build(batch, Shape::Traces, &set, 1 << 20, &mut Scratch::default()).unwrap();
            assert_eq!(built.stats.keys > 0 && built.stats.keys_bytes > 0, set.keys);
            let props = writer_properties(&ParquetOptions::default(), Shape::Traces).unwrap();
            let file = encode(batch, &props, 0, built.footer).unwrap();
            let ts = batch.column_by_name(col::TIMESTAMP_NS).unwrap().as_primitive::<arrow::datatypes::Int64Type>().values().to_vec();
            Source {
                file: LiveFile {
                    path: "data/source.parquet".to_string(),
                    rows: batch.num_rows() as u64,
                    size: file.bytes.len() as u64,
                    min_ts_ns: *ts.iter().min().unwrap(),
                    max_ts_ns: *ts.iter().max().unwrap(),
                    sorted: true,
                    day: None,
                    index: None,
                },
                data: file.bytes,
                index: built.sidecar,
            }
        };
        // Every trace of `batches`, with its rows in them one after another.
        let check = |file: &[u8], batches: &[RecordBatch]| {
            let (table, buckets) = index::puffin_keys(file).unwrap().expect("a file with keys");
            // What a reader asks for to have the directory holds the table.
            assert!(index::index_tail(file) > table.len() as u64 && table.as_ptr() as usize > index::puffin_blob(file).unwrap().1.as_ptr() as usize);
            let table = KeyTable::parse(table).unwrap();
            let mut wanted: BTreeMap<Vec<u8>, Vec<u32>> = BTreeMap::new();
            let mut row = 0u32;
            for batch in batches {
                for id in batch.column_by_name(col::TRACE_ID).unwrap().as_fixed_size_binary().iter() {
                    wanted.entry(id.unwrap().to_vec()).or_default().push(row);
                    row += 1;
                }
            }
            assert_eq!((table.rows, table.keys, table.listed), (u64::from(row), wanted.len() as u64, u64::from(row)));
            assert!(wanted.len() > 50 && wanted.values().any(|rows| rows.len() > 3));
            for (id, rows) in &wanted {
                let key = table.key(id);
                let bucket = table.bucket(key);
                assert_eq!(table.find(key, &buckets[bucket.start as usize..bucket.end as usize]).unwrap(), Found::Rows(rows.clone()));
            }
        };
        let keyed = "time-buckets,group-counts,seg3,positions,fields,minutes,keys";
        let sources: Vec<Source> = batches.iter().map(|batch| source(batch, keyed)).collect();
        check(sources[0].index.as_deref().unwrap(), &batches[..1]);
        let built = build(&sources, Shape::Traces).unwrap();
        let (file, _) = built.index.as_ref().expect("an index of every row");
        check(file, &batches);
        // The words are the merged file's as before.
        let rows: u32 = batches.iter().map(|batch| batch.num_rows() as u32).sum();
        assert!(terms_of(file)["api"].iter().all(|row| *row < rows) && terms_of(file)["api"].len() > 800);
        // Merged again with another file, and with one that has no keys:
        // that file is then one without them.
        let again = Source { file: LiveFile { rows: u64::from(rows), ..sources[0].file.clone() }, data: built.data.clone(), index: Some(Bytes::from(file.clone())) };
        let twice = build(&[again, source(&batches[2], keyed)], Shape::Traces).unwrap();
        check(&twice.index.as_ref().unwrap().0, &[&batches[..], &batches[2..]].concat());
        let unkeyed = build(&[source(&batches[0], keyed), source(&batches[1], "time-buckets,group-counts,seg3,positions,fields,minutes")], Shape::Traces).unwrap();
        assert!(index::puffin_keys(&unkeyed.index.as_ref().unwrap().0).unwrap().is_none());
        // A table of log records has no column to list its rows by.
        let logs = self::source(&batch(0, 500), keyed);
        assert!(index::puffin_keys(logs.index.as_deref().unwrap()).unwrap().is_none());
    }

    /// Log records with attributes: a resource's, repeated row after row,
    /// and a record's own, some in many rows and some in one.
    fn attributed(first: usize, rows: usize) -> RecordBatch {
        fn put(map: &mut crate::batch::MapCol, key: &[u8], value: &[u8]) {
            map.keys().push(key);
            map.values().push(value);
        }
        let mut b = LogBatchBuilder::new();
        for i in first..first + rows {
            b.push_timestamp(1_700_000_000_000_000_000 + (i as i64 % 700) * 250_000_000);
            b.observed_ns.push(0);
            b.trace_id.push(&[(i % 250) as u8 + 1; 16]);
            b.span_id.push(&[]);
            b.flags.push(0);
            b.sev_text.push(b"INFO");
            b.sev_num.push(9);
            b.service.push(format!("svc-{}", i % 3).as_bytes());
            b.body.push(format!("request {i:06} took {}ms", i * 7 % 1000).as_bytes());
            b.res_schema_url.push(b"");
            // A host in a row or two is found by a key, the others by a term.
            if i % 400 == 7 {
                put(&mut b.res_attrs, b"host.name", format!("spare-{i}").as_bytes());
            } else {
                put(&mut b.res_attrs, b"host.name", format!("host-{}", i % 4).as_bytes());
            }
            put(&mut b.res_attrs, b"pod", format!("pod-{}", i % 37).as_bytes());
            // Held by the maps that hold the pod, and by no other.
            put(&mut b.res_attrs, b"rack", format!("rack-{}", i % 37).as_bytes());
            put(&mut b.res_attrs, b"region", b"west");
            if i % 50 == 0 {
                // A key a second time, and one no term can hold.
                put(&mut b.res_attrs, b"pod", b"another");
                put(&mut b.res_attrs, b"odd\0key", b"x");
            }
            b.res_attrs.end_row();
            b.scope_schema_url.push(b"");
            b.scope_name.push(b"");
            b.scope_version.push(b"");
            if i % 3 == 0 {
                put(&mut b.scope_attrs, b"build", b"abc");
            }
            b.scope_attrs.end_row();
            if i % 7 != 0 {
                put(&mut b.log_attrs, b"level", format!("lvl-{}", i % 3).as_bytes());
                put(&mut b.log_attrs, b"request.id", format!("req-{i:06}").as_bytes());
                put(&mut b.log_attrs, b"user", format!("user-{}", i / 5).as_bytes());
            }
            if i % 5 == 0 {
                // In many rows, and longer than a term may be.
                put(&mut b.log_attrs, b"note", if i % 2 == 0 { "x" } else { "y" }.repeat(300).as_bytes());
            }
            if i % 11 == 0 {
                put(&mut b.log_attrs, b"empty", b"");
            }
            b.log_attrs.end_row();
            b.event_name.push(b"");
        }
        sort_by_time(&b.finish().0).unwrap()
    }

    /// Every attribute of `batches`, as what its term would be, with the
    /// rows holding it, the batches' rows one after another.
    fn attributes_in(batches: &[RecordBatch], shape: Shape) -> BTreeMap<Vec<u8>, Vec<u32>> {
        use arrow::array::Array;
        let mut out: BTreeMap<Vec<u8>, Vec<u32>> = BTreeMap::new();
        let mut row = 0u32;
        for batch in batches {
            for i in 0..batch.num_rows() {
                for (name, _) in index::attribute_columns_of(shape, true) {
                    let entries = batch.column_by_name(name).unwrap().as_map().value(i);
                    let (keys, values) = (entries.column(0).as_string::<i32>(), entries.column(1).as_string::<i32>());
                    let mut seen: Vec<&str> = Vec::new();
                    for entry in 0..entries.len() {
                        let key = keys.value(entry);
                        if seen.contains(&key) {
                            continue;
                        }
                        seen.push(key);
                        if !key.contains('\0') {
                            out.entry(index::attribute_term(name, key.as_bytes(), values.value(entry).as_bytes())).or_default().push(row);
                        }
                    }
                    // What was sent as a number or a boolean under the map:
                    // by its text, under the map of its type.
                    for typed in crate::batch::typed_names(name) {
                        let Some(map) = batch.column_by_name(&typed) else { continue };
                        let map = map.as_map();
                        let keys = crate::batch::map_keys(map);
                        let mut seen: Vec<&str> = Vec::new();
                        for entry in map.value_offsets()[i] as usize..map.value_offsets()[i + 1] as usize {
                            let key = keys.value(entry);
                            if seen.contains(&key) || key.contains('\0') {
                                continue;
                            }
                            seen.push(key);
                            let text = match map.values().data_type() {
                                arrow::datatypes::DataType::Int64 => index::int_text(map.values().as_primitive::<arrow::datatypes::Int64Type>().value(entry)),
                                arrow::datatypes::DataType::Float64 => index::double_text(map.values().as_primitive::<arrow::datatypes::Float64Type>().value(entry)),
                                _ => index::bool_text(map.values().as_boolean().value(entry)).to_string(),
                            };
                            out.entry(index::attribute_term(&typed, key.as_bytes(), text.as_bytes())).or_default().push(row);
                        }
                    }
                }
                row += 1;
            }
        }
        out
    }

    /// `batch` with the sources of its resource's and its scope's maps noted
    /// as a decoder notes them: the rows of a source hold one map, and a map
    /// came from three; or, not `repeating`, each row is a source of its own.
    fn sources_noted(batch: &RecordBatch, repeating: bool) -> RecordBatch {
        use arrow::array::Array;
        use arrow::datatypes::{DataType, Field, Schema};
        let mut fields: Vec<std::sync::Arc<Field>> = batch.schema().fields().iter().cloned().collect();
        let mut columns = batch.columns().to_vec();
        for name in [col::RESOURCE_ATTRIBUTES, col::SCOPE_ATTRIBUTES] {
            let maps = batch.column_by_name(name).unwrap().as_map();
            let mut met: BTreeMap<String, u32> = BTreeMap::new();
            let sources: Vec<u32> = (0..batch.num_rows())
                .map(|i| {
                    let entries = maps.value(i);
                    let (keys, values) = (entries.column(0).as_string::<i32>(), entries.column(1).as_string::<i32>());
                    let text: String = (0..entries.len()).map(|entry| format!("{:?}={:?};", keys.value(entry), values.value(entry))).collect();
                    let next = met.len() as u32;
                    if repeating { 7 + *met.entry(text).or_insert(next) * 3 + (i % 3) as u32 } else { i as u32 }
                })
                .collect();
            fields.push(std::sync::Arc::new(Field::new(crate::batch::source_column(name), DataType::UInt32, false)));
            columns.push(std::sync::Arc::new(arrow::array::UInt32Array::from(sources)));
        }
        RecordBatch::try_new(std::sync::Arc::new(Schema::new(fields)), columns).unwrap()
    }

    /// Checks that the index file of `batches`, each the rows of one file a
    /// worker wrote, finds every row of every attribute: under a term or
    /// under a key, by how many rows of its batch hold it. Returns how many
    /// attributes have rows under a term and how many under a key.
    fn check_attributes(file: &[u8], batches: &[RecordBatch], shape: Shape) -> (usize, usize) {
        use crate::keys::{Found, KeyTable};
        let wanted = attributes_in(batches, shape);
        let terms = terms_of(file);
        let (table, buckets) = index::puffin_keys(file).unwrap().expect("a file with keys");
        let table = KeyTable::parse(table).unwrap();
        let unknown: Vec<&String> = terms.keys().filter(|term| term.as_bytes()[0] == index::ATTRIBUTE_BYTE && !wanted.contains_key(term.as_bytes())).take(8).collect();
        assert!(unknown.is_empty(), "terms of no attribute of the rows: {unknown:?}");
        let (mut as_terms, mut as_keys) = (0, 0);
        for (term, rows) in &wanted {
            let text = String::from_utf8_lossy(term).into_owned();
            let of_term = terms.get(&text).cloned().unwrap_or_default();
            let key = table.key_of(index::attribute_hash(term));
            let bucket = table.bucket(key);
            let of_key = match table.find(key, &buckets[bucket.start as usize..bucket.end as usize]).unwrap() {
                Found::Rows(rows) => rows,
                Found::Absent => Vec::new(),
                Found::Many => panic!("{text:?} is in more rows than a key lists"),
            };
            // Each row is in one of the two.
            let mut all: Vec<u32> = of_term.iter().chain(&of_key).copied().collect();
            all.sort_unstable();
            assert_eq!(&all, rows, "{text:?}");
            // And all the rows of one batch in the same one.
            let value = term.len() - 1 - term.iter().rposition(|byte| *byte == 0).unwrap();
            let mut start = 0u32;
            for batch in batches {
                let end = start + batch.num_rows() as u32;
                let within = |rows: &[u32]| rows.iter().filter(|row| (start..end).contains(row)).count();
                let (under_term, under_key) = (within(&of_term), within(&of_key));
                let held = under_term + under_key;
                let wanted = if held >= 16 && value <= index::ATTRIBUTE_VALUE_MAX { (held, 0) } else { (0, held) };
                assert_eq!((under_term, under_key), wanted, "{text:?} in rows {start}..{end}");
                start = end;
            }
            as_terms += usize::from(!of_term.is_empty());
            as_keys += usize::from(!of_key.is_empty());
        }
        (as_terms, as_keys)
    }

    /// Whose attributes an index holds is the table's to say, and tables
    /// of each kind are written and merged by one process.
    #[test]
    fn an_index_asked_for_the_resources_attributes_holds_those_and_the_scopes_alone() {
        let set = "time-buckets,group-counts,seg3,positions,fields,minutes,resource-attributes";
        let maps = "resource_attributes,scope_attributes";
        let batches = [attributed(0, 9000), attributed(9000, 300)];
        let sources: Vec<Source> = batches.iter().map(|batch| source(batch, set)).collect();
        let term = |map: &str, key: &str, value: &str| String::from_utf8(index::attribute_term(map, key.as_bytes(), value.as_bytes())).unwrap();
        let holds = |file: &[u8], rows: usize| {
            assert_eq!(index::puffin_keys_of(file).unwrap(), Some((None, maps.to_string())));
            let (meta, _) = index::puffin_blob(file).unwrap();
            assert!(meta["properties"][index::FIELDS_PROPERTY].as_str().unwrap().ends_with(&format!("timestamp/minute,{maps}")));
            let terms = terms_of(file);
            assert_eq!(terms[&term("resource_attributes", "region", "west")].len(), rows);
            assert!(terms.contains_key(&term("scope_attributes", "build", "abc")) && !terms.contains_key(&term("log_attributes", "empty", "")));
        };
        holds(sources[0].index.as_deref().unwrap(), 9000);
        let merged = build(&sources, Shape::Otel).unwrap();
        holds(&merged.index.as_ref().unwrap().0, terms_of(sources[1].index.as_deref().unwrap())[&term("resource_attributes", "region", "west")].len() + 9000);
        // Beside it in the same process, an index of every attribute.
        let all = source(&batches[0], "time-buckets,group-counts,seg3,positions,fields,minutes,attributes");
        assert!(terms_of(all.index.as_deref().unwrap()).contains_key(&term("log_attributes", "empty", "")));
        assert_eq!(index::Attributes::Resource.maps(Shape::Traces).len(), 2);
        assert_eq!(index::Attributes::All.maps(Shape::Metrics).len(), 3);
        assert!(index::Attributes::None.maps(Shape::Otel).is_empty());
    }

    #[test]
    fn the_rows_of_each_attribute_are_found_and_stay_found_through_a_merge() {
        use crate::keys::{Found, KeyTable};
        let set = "time-buckets,group-counts,seg3,positions,fields,minutes,attributes";
        let maps = "log_attributes,resource_attributes,scope_attributes";
        let batches = [attributed(0, 9000), attributed(9000, 300), attributed(9300, 6000)];
        let sources: Vec<Source> = batches.iter().map(|batch| source(batch, set)).collect();
        for (source, batch) in sources.iter().zip(&batches) {
            let file = source.index.as_deref().unwrap();
            let (as_terms, as_keys) = check_attributes(file, std::slice::from_ref(batch), Shape::Otel);
            // Fewer rows hold each attribute in a file of fewer rows.
            assert!(if batch.num_rows() >= 6000 { as_terms > 40 } else { as_terms == 10 } && as_keys > 250, "{as_terms} {as_keys}");
            assert_eq!(index::puffin_keys_of(file).unwrap(), Some((None, maps.to_string())));
            let (meta, _) = index::puffin_blob(file).unwrap();
            assert_eq!(meta["properties"][index::FIELDS_PROPERTY].as_str(), Some(format!("scope_name,service_name,severity_text,severity_number/level,timestamp/minute,{maps}").as_str()));
        }
        // Told which rows had their maps from one message, the index reads a
        // map once for each message, and finds the same rows; and what says
        // so is no column of the file.
        // The same with the strings of those maps kept once each, as the
        // decoder hands them on: the index finds the same rows, and the
        // data is the same file.
        for repeating in [true, false] {
            let noted = sources_noted(&batches[0], repeating);
            let files: Vec<Source> = [noted.clone(), crate::parquet_out::said_once(&noted, 0).unwrap()].iter().map(|batch| source(batch, set)).collect();
            for noted in &files {
                assert_eq!(check_attributes(noted.index.as_deref().unwrap(), &batches[..1], Shape::Otel), check_attributes(sources[0].index.as_deref().unwrap(), &batches[..1], Shape::Otel));
                assert_eq!(noted.data.len(), sources[0].data.len());
            }
            assert!(files[1].data == sources[0].data, "the data of maps kept once differs");
        }
        // A second entry under a key is no attribute of its row, and neither
        // is an entry under a key that holds a zero byte.
        let terms = terms_of(sources[0].index.as_deref().unwrap());
        let term = |map: &str, key: &str, value: &str| String::from_utf8(index::attribute_term(map, key.as_bytes(), value.as_bytes())).unwrap();
        assert_eq!(terms[&term("resource_attributes", "region", "west")].len(), 9000);
        assert_eq!(terms[&term("scope_attributes", "build", "abc")].len(), 3000);
        assert_eq!(terms[&term("log_attributes", "empty", "")].len(), 9000usize.div_ceil(11));
        assert!(!terms.contains_key(&term("resource_attributes", "pod", "another")) && !terms.keys().any(|term| term.contains("odd")));
        // No word of the text is an attribute, and no attribute a word.
        assert!(terms.keys().filter(|term| index::is_word(term.as_bytes())).all(|term| term.chars().all(|c| c.is_ascii_alphanumeric())));

        // Merged, and merged again: each source's rows stay where they were.
        let built = build(&sources, Shape::Otel).unwrap();
        let (file, _) = built.index.as_ref().expect("an index of every row");
        let (as_terms, as_keys) = check_attributes(file, &batches, Shape::Otel);
        assert!(as_terms > 40 && as_keys > 400, "{as_terms} {as_keys}");
        assert_eq!(index::puffin_keys_of(file).unwrap(), Some((None, maps.to_string())));
        let (meta, _) = index::puffin_blob(file).unwrap();
        assert!(meta["properties"][index::FIELDS_PROPERTY].as_str().unwrap().ends_with(maps));
        let rows: u64 = batches.iter().map(|batch| batch.num_rows() as u64).sum();
        let again = Source { file: LiveFile { rows, ..sources[0].file.clone() }, data: built.data.clone(), index: Some(Bytes::from(file.clone())) };
        let more = attributed(20_000, 700);
        let twice = build(&[again, source(&more, set)], Shape::Otel).unwrap();
        check_attributes(&twice.index.as_ref().unwrap().0, &[&batches[..], std::slice::from_ref(&more)].concat(), Shape::Otel);
        // A file that holds no attributes is of no table whose others do.
        let mixed = [source(&batches[0], set), source(&batches[1], "time-buckets,group-counts,seg3,positions,fields,minutes")];
        assert!(build(&mixed, Shape::Otel).err().expect("a refusal").to_string().contains("damaged"));

        // A file of several row groups: a key gives a row's place in the
        // file, whichever row group it is in.
        let several = index::build(&batches[0], Shape::Otel, &set.parse().unwrap(), 1000, &mut Scratch::default()).unwrap();
        assert!(several.stats.attribute_terms > 9 * 40 && several.stats.attribute_keyed_rows > 9000 && several.stats.attribute_rows > 9000 * 4);
        let file = several.sidecar.as_deref().unwrap();
        let (table, buckets) = index::puffin_keys(file).unwrap().unwrap();
        let table = KeyTable::parse(table).unwrap();
        for (term, rows) in attributes_in(&batches[..1], Shape::Otel).iter().filter(|(term, _)| term.starts_with(&index::attribute_term("log_attributes", b"request.id", b""))) {
            let key = table.key_of(index::attribute_hash(term));
            let bucket = table.bucket(key);
            assert_eq!(table.find(key, &buckets[bucket.start as usize..bucket.end as usize]).unwrap(), Found::Rows(rows.clone()));
        }

        // Spans: the keys hold the rows of each trace and the attributes
        // few rows hold, and say so.
        let spans = [crate::spangen::generated(3_000, 5), crate::spangen::generated(2_000, 6)];
        let keyed: IndexSet = "time-buckets,group-counts,seg3,positions,fields,minutes,keys,attributes".parse().unwrap();
        let built = index::build(&spans[0], Shape::Traces, &keyed, 1 << 20, &mut Scratch::default()).unwrap();
        let file = built.sidecar.as_deref().unwrap();
        assert_eq!(index::puffin_keys_of(file).unwrap(), Some((Some("trace_id".to_string()), "resource_attributes,scope_attributes,span_attributes".to_string())));
        let (as_terms, as_keys) = check_attributes(file, &spans[..1], Shape::Traces);
        assert!(as_terms > 20 && as_keys > 100, "{as_terms} {as_keys}");
        let (table, buckets) = index::puffin_keys(file).unwrap().unwrap();
        let table = KeyTable::parse(table).unwrap();
        let mut traces: BTreeMap<Vec<u8>, Vec<u32>> = BTreeMap::new();
        for (row, id) in spans[0].column_by_name(col::TRACE_ID).unwrap().as_fixed_size_binary().iter().enumerate() {
            traces.entry(id.unwrap().to_vec()).or_default().push(row as u32);
        }
        for (id, rows) in &traces {
            let key = table.key(id);
            let bucket = table.bucket(key);
            assert_eq!(table.find(key, &buckets[bucket.start as usize..bucket.end as usize]).unwrap(), Found::Rows(rows.clone()));
        }
    }

    #[test]
    fn merged_indexes_keep_the_values_of_columns() {
        let batches = [batch(0, 9000), batch(9000, 300), batch(9300, 6000)];
        for set in ["time-buckets,group-counts,seg3,fields", "time-buckets,group-counts,seg3,positions,fields"] {
            let sources: Vec<Source> = batches.iter().map(|b| source(b, set)).collect();
            let built = build(&sources, Shape::Otel).unwrap();
            let (file, terms) = built.index.unwrap();
            let (meta, _) = index::puffin_blob(&file).unwrap();
            assert_eq!(meta["properties"][index::FIELDS_PROPERTY].as_str(), Some("scope_name,service_name,severity_text,severity_number/level"), "{set}");
            // Every row is under the term of its severity number, as the
            // column has it.
            let mut wanted: BTreeMap<String, Vec<u32>> = BTreeMap::new();
            let mut row = 0u32;
            for batch in &batches {
                for number in batch.column_by_name(col::SEVERITY_NUMBER).unwrap().as_primitive::<arrow::datatypes::Int32Type>().values() {
                    let value = index::severity_value(i64::from(*number));
                    wanted.entry(String::from_utf8(index::field_term(index::SEVERITY_FIELD, value.as_bytes())).unwrap()).or_default().push(row);
                    row += 1;
                }
            }
            let prefix = String::from_utf8(index::field_prefix(index::SEVERITY_FIELD)).unwrap();
            let held: BTreeMap<String, Vec<u32>> = terms_of(&file).into_iter().filter(|(term, _)| term.starts_with(&prefix)).collect();
            assert!(held == wanted && !wanted.is_empty(), "{set}");
            let levels = wanted.len();
            let found = terms_of(&file);
            assert_eq!(found.len() as u64, terms);
            // What the rows say, in the order the merged file has them.
            for column in index::FIELD_COLUMNS {
                let mut wanted: BTreeMap<String, Vec<u32>> = BTreeMap::new();
                let mut row = 0u32;
                for batch in &batches {
                    for value in batch.column_by_name(column).unwrap().as_string::<i32>().iter() {
                        wanted.entry(String::from_utf8(index::field_term(column, value.unwrap().as_bytes())).unwrap()).or_default().push(row);
                        row += 1;
                    }
                }
                let prefix = String::from_utf8(index::field_prefix(column)).unwrap();
                let held: BTreeMap<String, Vec<u32>> = found.iter().filter(|(term, _)| term.starts_with(&prefix)).map(|(term, rows)| (term.clone(), rows.clone())).collect();
                assert!(held == wanted, "{column} with {set}");
            }
            // Three services, two severities, one scope, and the severity
            // numbers: and the words as they are without the values.
            assert_eq!(found.keys().filter(|term| term.starts_with('\0')).count(), 6 + levels);
            let words: Vec<Source> = batches.iter().map(|b| source(b, set.trim_end_matches(",fields"))).collect();
            let (file, _) = build(&words, Shape::Otel).unwrap().index.unwrap();
            let (meta, _) = index::puffin_blob(&file).unwrap();
            assert!(meta["properties"].get(index::FIELDS_PROPERTY).is_none());
            let without: BTreeMap<String, Vec<u32>> = found.into_iter().filter(|(term, _)| !term.starts_with('\0')).collect();
            assert!(without == terms_of(&file), "{set}");
        }
        // Sources that do not all hold the values, which no table has: they
        // are not merged, and what is said names one of them.
        let mixed = [source(&batches[0], "time-buckets,group-counts,seg3,fields"), source(&batches[1], "time-buckets,group-counts,seg3")];
        assert!(build(&mixed, Shape::Otel).err().expect("a refusal").to_string().contains("damaged"));
    }

    #[test]
    fn merged_indexes_keep_the_rows_of_each_minute() {
        // The rows of each source span the same three minutes and a little.
        let batches = [batch(0, 9000), batch(9000, 300), batch(9300, 6000)];
        for set in ["time-buckets,group-counts,seg3,minutes", "time-buckets,group-counts,seg3,positions,fields,minutes"] {
            let sources: Vec<Source> = batches.iter().map(|b| source(b, set)).collect();
            let (file, _) = build(&sources, Shape::Otel).unwrap().index.unwrap();
            let (meta, _) = index::puffin_blob(&file).unwrap();
            let named = index::indexed_fields(Shape::Otel, set.contains("fields"), true, index::Attributes::None).join(",");
            assert_eq!(meta["properties"][index::FIELDS_PROPERTY].as_str(), Some(named.as_str()), "{set}");
            // What the rows say, in the order the merged file has them.
            let mut wanted: BTreeMap<String, Vec<u32>> = BTreeMap::new();
            let mut row = 0u32;
            for batch in &batches {
                for time in batch.column_by_name(col::TIMESTAMP).unwrap().as_primitive::<arrow::datatypes::TimestampMicrosecondType>().values() {
                    let value = index::minute_value(index::minute_of(*time));
                    wanted.entry(String::from_utf8(index::field_term(index::MINUTE_FIELD, value.as_bytes())).unwrap()).or_default().push(row);
                    row += 1;
                }
            }
            assert!(wanted.len() >= 3, "the rows span {} minutes", wanted.len());
            let prefix = String::from_utf8(index::field_prefix(index::MINUTE_FIELD)).unwrap();
            let found = terms_of(&file);
            let held: BTreeMap<String, Vec<u32>> = found.iter().filter(|(term, _)| term.starts_with(&prefix)).map(|(term, rows)| (term.clone(), rows.clone())).collect();
            assert!(held == wanted, "{set}");
            // A minute's value names the minute, and the values are in time order.
            let minutes: Vec<i64> = held.keys().map(|term| index::value_minute(&term[prefix.len()..]).unwrap()).collect();
            assert!(minutes.windows(2).all(|pair| pair[0] < pair[1]));
        }
        // A comparison of the severity number is the terms of whole classes.
        use index::Compare;
        let values = |compare, number| index::severity_values(compare, number).map(|values| values.join(" "));
        assert_eq!(values(Compare::Eq, 13).as_deref(), Some("13"));
        assert_eq!(values(Compare::GtEq, 22).as_deref(), Some("22 23 24 >"));
        assert_eq!(values(Compare::Gt, 22).as_deref(), Some("23 24 >"));
        assert_eq!(values(Compare::Gt, 24).as_deref(), Some(">"));
        assert_eq!(values(Compare::GtEq, 0).map(|v| v.split(' ').count()), Some(26));
        assert_eq!(values(Compare::Lt, 2).as_deref(), Some("< 00 01"));
        assert_eq!(values(Compare::LtEq, 1).as_deref(), Some("< 00 01"));
        assert_eq!(values(Compare::Lt, 0).as_deref(), Some("<"));
        assert_eq!(values(Compare::LtEq, 24).map(|v| v.split(' ').count()), Some(26));
        // Not when it divides the numbers below 0 or above 24, which the
        // index lists as one.
        for (compare, number) in [(Compare::Eq, -1), (Compare::Eq, 25), (Compare::GtEq, -1), (Compare::Gt, 25), (Compare::GtEq, 26), (Compare::Lt, -1), (Compare::LtEq, 25), (Compare::Lt, 27), (Compare::Gt, i64::MAX), (Compare::Lt, i64::MIN)] {
            assert_eq!(index::severity_values(compare, number), None, "{compare:?} {number}");
        }
        assert_eq!((index::severity_value(-7), index::severity_value(0), index::severity_value(24), index::severity_value(25)), ("<".to_string(), "00".to_string(), "24".to_string(), ">".to_string()));
        assert_eq!(index::minute_of(-1), -1);
        assert_eq!(index::value_minute(&index::minute_value(-1)), Some(-1));
        assert_eq!(index::minute_value(28_333_333), "0028333333");
    }

    #[test]
    fn merged_files_hold_the_rows_and_the_index_of_their_sources() {
        // Three files of different sizes; the newer index layout and siglake 0.5's.
        for layout in ["seg3", "seg2"] {
            let batches = [batch(0, 9000), batch(9000, 300), batch(9300, 6000)];
            let sources: Vec<Source> = batches.iter().map(|b| source(b, &format!("time-buckets,group-counts,{layout}"))).collect();
            assert!(sources.iter().all(|s| s.index.is_some()));
            let built = build(&sources, Shape::Otel).unwrap();

            // The rows, in the order of the sources, a row group for each.
            let merged = built.data;
            assert_eq!(built.metadata.num_row_groups(), 3);
            assert_eq!(built.metadata.file_metadata().num_rows(), 15_300);
            let reader = ParquetRecordBatchReaderBuilder::try_new(merged.clone()).unwrap().with_batch_size(100_000).build().unwrap();
            let read: Vec<RecordBatch> = reader.collect::<Result<_, _>>().unwrap();
            let expected = bodies(&batches);
            assert_eq!(bodies(&read), expected);
            assert_eq!(read.iter().map(|b| b.num_columns()).max(), Some(batches[0].num_columns()));
            // Page indexes came along, so a reader can still skip pages.
            assert!(built.metadata.page_index().is_some_and(|index| index.offset_index(0, 0).is_some() && index.offset_index(2, 0).is_some()));

            // The index: what indexing all the rows at once gives.
            let all = StringArray::from(expected.clone());
            let whole = index::seg3_index(&all, 1 << 20, index::SEG3_BLOCK_BYTES).unwrap();
            let whole = index::puffin_file(SEG3_BLOB_TYPE, 10, &whole, None, &[]).unwrap();
            let (file, terms) = built.index.unwrap();
            let found = terms_of(&file);
            assert_eq!(found.len() as u64, terms);
            assert_eq!(found, terms_of(&whole));
            assert_eq!(found["request"], (0..15_300).collect::<Vec<u32>>());
            let one = &found["009100"];
            assert!(one.len() == 1 && expected[one[0] as usize].contains("request 009100 "), "{one:?}");

            // The counts add up.
            let kv = |key: &str| built.metadata.file_metadata().key_value_metadata().unwrap().iter().find(|kv| kv.key == key).unwrap().value.clone().unwrap();
            let minutes = index::decode_minutes(&kv(TIME_BUCKETS_KEY)).unwrap();
            assert_eq!(minutes.values().sum::<u64>(), 15_300);
            let counts = index::decode_group_counts(&kv(GROUP_COUNTS_KEY)).unwrap();
            assert_eq!(counts[col::SEVERITY_TEXT].values["ERROR"], 1700);
            assert_eq!(counts[col::SERVICE_NAME].values.values().sum::<u64>(), 15_300);
        }
    }

    /// Files that each count a service by a name of more than half of what a
    /// file's counts may be: of one name the merged file counts it as they
    /// do, and of two it leaves the column out and counts the others.
    #[test]
    fn a_merged_file_leaves_out_a_column_whose_values_are_too_long_together() {
        let of = |service: &str| {
            let rows = batch(0, 3);
            let (at, mut columns) = (rows.schema().index_of(col::SERVICE_NAME).unwrap(), rows.columns().to_vec());
            columns[at] = Arc::new(StringArray::from(vec![service; 3]));
            source(&RecordBatch::try_new(rows.schema(), columns).unwrap(), "group-counts")
        };
        let counted = |sources: &[Source]| {
            let built = build(sources, Shape::Otel).unwrap();
            let said = built.metadata.file_metadata().key_value_metadata().unwrap().iter().find(|kv| kv.key == GROUP_COUNTS_KEY).unwrap().value.clone().unwrap();
            index::decode_group_counts(&said).unwrap()
        };
        let names = ["a", "b"].map(|letter| letter.repeat(GROUP_COUNT_BYTES / 2 + 1));
        let one = counted(&[of(&names[0]), of(&names[0])]);
        assert_eq!(one[col::SERVICE_NAME].values.values().collect::<Vec<_>>(), [&6]);
        let two = counted(&[of(&names[0]), of(&names[1])]);
        assert!(!two.contains_key(col::SERVICE_NAME) && two[col::SEVERITY_TEXT].values.values().sum::<u64>() == 6, "{:?}", two.keys());
    }

    #[test]
    fn files_are_divided_by_size_and_never_across_days() {
        let file = |n: u64, day: Option<i32>, rows: u64| LiveFile { path: format!("f{n}"), rows, size: 1, min_ts_ns: n as i64, max_ts_ns: n as i64, sorted: true, day, index: None };
        let sizes = |parts: &[Vec<LiveFile>]| parts.iter().map(|p| p.iter().map(|f| f.rows).sum::<u64>()).collect::<Vec<_>>();
        let files: Vec<LiveFile> = (0..39).map(|n| file(n, None, 550)).collect();
        assert_eq!(sizes(&divide(files.clone(), 10_000)), [11_000, 10_450]);
        assert_eq!(sizes(&divide(files.clone(), 100_000)), [21_450]);
        assert_eq!(sizes(&divide(files[..3].to_vec(), 100)).iter().sum::<u64>(), 1650);
        let mut days: Vec<LiveFile> = (0..10).map(|n| file(n, Some(1), 500)).collect();
        days.extend((10..14).map(|n| file(n, Some(2), 500)));
        let parts = divide(days, 4000);
        assert_eq!(sizes(&parts), [5000, 2000]);
        assert!(parts.iter().all(|p| p.iter().all(|f| f.day == p[0].day)));
    }

    #[test]
    fn late_commits_are_merged_with_late_commits_only() {
        let policy = Policy { target_rows: 10_000, merge_factor: 10, max_merge_factor: 12, min_level_rows: 100, ..Policy::default() };
        let commit = |n: usize, late: bool| -> Commit {
            let manifest = ManifestRef { path: format!("m{n}"), length: 0, sequence_number: n as i64, min_sequence_number: n as i64, added_snapshot_id: 0, added_files: 0, existing_files: 0, deleted_files: 0, added_rows: 100, existing_rows: 0, deleted_rows: 0, days: None };
            let name = |k: usize| format!("s3://b/t/data/{}c{n}-{k}.parquet", if late { "late-" } else { "" });
            (manifest, Arc::new((0..4).map(|k| LiveFile { path: name(k), rows: 25, size: 1, min_ts_ns: n as i64, max_ts_ns: n as i64, sorted: true, day: None, index: None }).collect()))
        };
        // Ten commits of each kind, turn about: a merge of each, and no
        // merge of both.
        let tasks = plan((0..20).map(|n| commit(n, n % 2 == 1)).collect(), &policy, Waiting::Wait);
        assert_eq!(tasks.len(), 2);
        for task in &tasks {
            let late: Vec<bool> = task.manifests.iter().flat_map(|(_, files)| files.iter().map(|f| crate::batch::is_late(&f.path))).collect();
            assert!(late.iter().all(|file| *file == late[0]));
            assert_eq!((task.manifests.len(), task.outputs.len()), (10, 1));
        }
        assert_ne!(crate::batch::is_late(&tasks[0].outputs[0][0].path), crate::batch::is_late(&tasks[1].outputs[0][0].path));
        // Nine of each wait, though eighteen commits of one kind would not.
        assert!(plan((0..18).map(|n| commit(n, n % 2 == 1)).collect(), &policy, Waiting::Wait).is_empty());
        assert_eq!(plan((0..18).map(|n| commit(n, false)).collect(), &policy, Waiting::Wait).len(), 1);
    }

    /// Where late rows are folded into their days, the late rows of a day
    /// are put together with that day's and no other's; so are the late
    /// rows of several days with one another, and those of thin days.
    /// Where they are not folded, the late rows of a day go with those of
    /// several days and of other days, and those of thin days stay apart.
    #[test]
    fn the_late_rows_of_a_day_are_merged_with_that_day_only_where_they_are_folded() {
        const DAY: i64 = crate::batch::DAY_NS;
        let policy = Policy { target_rows: 10_000, merge_factor: 10, max_merge_factor: 12, min_level_rows: 100, ..Policy::default() };
        let manifest = |n: usize| ManifestRef { path: format!("m{n}"), length: 0, sequence_number: n as i64, min_sequence_number: n as i64, added_snapshot_id: 0, added_files: 0, existing_files: 0, deleted_files: 0, added_rows: 0, existing_rows: 0, deleted_rows: 0, days: None };
        // Commit `n` of two files of the lane its number says: the late
        // rows of day 3, of day 5, of both days, and of thin days.
        let lanes = [Lane::Day(3), Lane::Day(5), Lane::Mixed, Lane::Thin];
        let commit = |n: usize| -> Commit {
            let (prefix, first, last) = match lanes[n % 4] {
                Lane::Day(day) => ("late-", day, day),
                Lane::Thin => ("late-thin-f-", 3, 5),
                _ => ("late-", 3, 5),
            };
            let files = (0..2).map(|k| LiveFile { path: format!("s3://b/t/data/{prefix}c{n}-{k}.parquet"), rows: 25, size: 1, min_ts_ns: first * DAY + n as i64, max_ts_ns: last * DAY + n as i64, sorted: false, day: None, index: None });
            (manifest(n), Arc::new(files.collect()))
        };
        let of = |task: &Task| -> Lane {
            let all: Vec<Lane> = task.manifests.iter().flat_map(|(_, files)| files.iter().map(|f| crate::batch::lane(&f.path, f.min_ts_ns, f.max_ts_ns))).collect();
            assert!(all.iter().all(|lane| *lane == all[0]), "{all:?}");
            all[0]
        };
        {
            let policy = Policy { fold_late: true, ..policy };
            // Ten commits of each, turn about: a merge of each, of ten.
            let tasks = plan((0..40).map(commit).collect(), &policy, Waiting::Wait);
            let mut merged: Vec<Lane> = tasks.iter().map(of).collect();
            merged.sort();
            assert_eq!(merged, [Lane::Mixed, Lane::Thin, Lane::Day(3), Lane::Day(5)]);
            assert!(tasks.iter().all(|task| task.manifests.len() == 10 && task.outputs.len() == 1 && !task.fold && !task.old));
            // Nine of each wait, though thirty-six commits of one would not.
            assert!(plan((0..36).map(commit).collect(), &policy, Waiting::Wait).is_empty());
            // A table at rest puts each lane's together, and no two lanes'.
            let tasks = plan((0..8).map(commit).collect(), &policy, Waiting::Settle);
            assert_eq!((tasks.len(), tasks.iter().map(of).collect::<std::collections::BTreeSet<Lane>>().len()), (4, 4));
        }
        {
            // Not folded: the late rows of day 3, of day 5 and of both are
            // one another's company, thirty commits of them, and the ten
            // of thin days are not theirs.
            let policy = Policy { fold_late: false, ..policy };
            let lanes_in = |task: &Task| -> std::collections::BTreeSet<Lane> { task.manifests.iter().flat_map(|(_, files)| files.iter().map(|f| crate::batch::lane(&f.path, f.min_ts_ns, f.max_ts_ns))).collect() };
            let tasks = plan((0..40).map(commit).collect(), &policy, Waiting::Wait);
            let mut taken: Vec<(usize, bool, usize)> = tasks.iter().map(|task| (task.manifests.len(), lanes_in(task).contains(&Lane::Thin), lanes_in(task).len())).collect();
            taken.sort();
            // The most a merge takes of thirty alike is twelve, twice, and
            // the six left wait for four more.
            assert_eq!(taken, [(10, true, 1), (12, false, 3), (12, false, 3)]);
            assert!(tasks.iter().all(|task| task.outputs.len() == 1 && !task.fold && !task.old));
            // Three commits of each wait: nine of late rows are not ten.
            assert!(plan((0..12).map(commit).collect(), &policy, Waiting::Wait).is_empty());
            // A table at rest is left a file of late rows and one of thin days.
            let tasks = plan((0..8).map(commit).collect(), &policy, Waiting::Settle);
            let mut taken: Vec<(usize, bool, usize)> = tasks.iter().map(|task| (task.manifests.len(), lanes_in(task).contains(&Lane::Thin), lanes_in(task).len())).collect();
            taken.sort();
            assert_eq!(taken, [(2, true, 1), (6, false, 3)]);
        }
        // What a merge names its file by: the files it took.
        assert_eq!(crate::batch::merged_prefix(["s3://b/t/data/late-thin-f-1.parquet", "data/late-thin-m-2.parquet"]), "late-thin-");
        assert_eq!(crate::batch::merged_prefix(["data/late-f-1.parquet", "data/late-ab-00-000001.parquet"]), "late-");
        assert_eq!(crate::batch::merged_prefix(["data/late-f-1.parquet", "data/late-thin-f-1.parquet"]), "late-");
        assert_eq!(crate::batch::merged_prefix(["data/ab-00-000001.parquet", "data/ab-00-000002.parquet"]), "");
        assert!(was_merged("data/late-thin-m-0123456789abcdef0123456789abcdef.parquet") && !was_merged("data/late-f-0123456789abcdef0123456789abcdef.parquet") && !was_merged("data/late-thin-f-0123456789abcdef0123456789abcdef.parquet"));
    }

    /// Where late rows are folded into their days, a commit of late rows
    /// of several days is written again once it holds a file that is not
    /// small, or has waited as long as makes a file old; until then it is
    /// put together with others like it.
    #[test]
    fn files_of_late_rows_of_several_days_are_folded_once_they_are_not_small_or_have_waited() {
        const DAY: i64 = crate::batch::DAY_NS;
        const HOUR_MS: i64 = 3_600_000;
        let now_ms = 1_800_000_000_000i64;
        let policy = Policy { target_rows: 10_000, merge_factor: 10, max_merge_factor: 12, min_level_rows: 100, old_target_rows: 100_000, old_after_ns: HOUR_MS * 1_000_000, fold_late: true, max_file_bytes: 0 };
        // A commit written `ago_ms` before now, of late rows of days 3 to
        // 5, in files of these rows. Its name says when it was written.
        let commit = |n: usize, ago_ms: i64, rows: &[u64]| -> Commit {
            let path = format!("s3://b/t/metadata/{:012x}7{n:019x}-w-m0.avro", now_ms - ago_ms);
            assert_eq!(crate::iceberg::manifest_time_ms(&path), Some(now_ms - ago_ms));
            let manifest = ManifestRef { path, length: 0, sequence_number: n as i64, min_sequence_number: n as i64, added_snapshot_id: 0, added_files: 0, existing_files: 0, deleted_files: 0, added_rows: 0, existing_rows: 0, deleted_rows: 0, days: None };
            let files = rows.iter().enumerate().map(|(k, &rows)| LiveFile { path: format!("s3://b/t/data/late-c{n}-{k}.parquet"), rows, size: 1, min_ts_ns: 3 * DAY + n as i64, max_ts_ns: 5 * DAY + n as i64, sorted: false, day: None, index: None });
            (manifest, Arc::new(files.collect()))
        };
        let none = HashSet::new();
        let at = |commits: Vec<Commit>, policy: &Policy, what: Waiting, now_ms: i64, busy: &HashSet<String>| -> Vec<(Vec<i64>, bool, bool, usize)> {
            let mut tasks: Vec<(Vec<i64>, bool, bool, usize)> = plan_but(commits, policy, what, 6 * DAY, now_ms, busy)
                .into_iter()
                .map(|task| {
                    assert_eq!(task.outputs.iter().map(Vec::len).sum::<usize>(), task.manifests.iter().map(|(_, files)| files.len()).sum::<usize>());
                    (task.manifests.iter().map(|(manifest, _)| manifest.sequence_number).collect(), task.fold, task.old, task.outputs.len())
                })
                .collect();
            tasks.sort();
            tasks
        };
        // Small ones wait, as late rows did: three of them, and ten are
        // put together and not folded.
        assert!(at((0..3).map(|n| commit(n, 0, &[100, 100])).collect(), &policy, Waiting::Wait, now_ms, &none).is_empty());
        assert_eq!(at((0..10).map(|n| commit(n, 0, &[100, 100])).collect(), &policy, Waiting::Wait, now_ms, &none), [((0..10).collect::<Vec<i64>>(), false, false, 1)]);
        // One with a file of half the target's rows is folded, its files
        // together in one task, as work on files of days long past.
        assert_eq!(at(vec![commit(0, 0, &[100, 100]), commit(1, 0, &[6000, 100])], &policy, Waiting::Wait, now_ms, &none), [(vec![1], true, true, 1)]);
        // Such commits are folded together until they hold the target's
        // rows, in the order of their rows' times.
        let big = |count: usize| (0..count).rev().map(|n| commit(n, 0, &[6000])).collect::<Vec<Commit>>();
        assert_eq!(at(big(2), &policy, Waiting::Wait, now_ms, &none), [(vec![0, 1], true, true, 1)]);
        assert_eq!(at(big(3), &policy, Waiting::Wait, now_ms, &none), [(vec![0, 1], true, true, 1), (vec![2], true, true, 1)]);
        // None that a merge is reading is planned again.
        let busy: HashSet<String> = big(3).iter().filter(|(manifest, _)| manifest.sequence_number == 1).map(|(manifest, _)| manifest.path.clone()).collect();
        assert_eq!(at(big(3), &policy, Waiting::Wait, now_ms, &busy), [(vec![0, 2], true, true, 1)]);
        // A small one that has waited over an hour is folded too, by the
        // clock: not where the clock is not given.
        let waited = || vec![commit(0, 2 * HOUR_MS, &[100, 100]), commit(1, HOUR_MS / 2, &[100])];
        assert_eq!(at(waited(), &policy, Waiting::Wait, now_ms, &none), [(vec![0], true, true, 1)]);
        assert!(at(waited(), &policy, Waiting::Wait, i64::MIN, &none).is_empty());
        // A table at rest puts the small ones together; told to leave
        // nothing waiting, every one is folded.
        assert_eq!(at(waited(), &policy, Waiting::Settle, i64::MIN, &none), [(vec![0, 1], false, false, 1)]);
        assert_eq!(at(waited(), &policy, Waiting::All, i64::MIN, &none), [(vec![0, 1], true, true, 1)]);
        // Where late rows are not folded, nothing is: the file that is not
        // small is left as it is.
        let plain = Policy { fold_late: false, ..policy };
        assert!(at(vec![commit(0, 2 * HOUR_MS, &[100, 100]), commit(1, 0, &[6000, 100])], &plain, Waiting::Wait, now_ms, &none).is_empty());

        // A fold is planned after what is due of the rows that came on time.
        let own = |n: usize| -> Commit {
            let files = (0..2).map(|k| LiveFile { path: format!("s3://b/t/data/c{n}-{k}.parquet"), rows: 100, size: 1, min_ts_ns: 3 * DAY + n as i64, max_ts_ns: 3 * DAY + n as i64, sorted: false, day: None, index: None });
            (commit(n, 0, &[]).0, Arc::new(files.collect()))
        };
        let both: Vec<Commit> = (0..10).map(own).chain([commit(10, 0, &[6000])]).collect();
        let tasks = plan_but(both, &policy, Waiting::Wait, 6 * DAY, now_ms, &none);
        assert_eq!(tasks.iter().map(|task| (task.fold, task.manifests.len())).collect::<Vec<_>>(), [(false, 10), (true, 1)]);

        // What is to be folded is not gathered, as what no merge takes
        // again is: only where nothing is folded.
        let commits = || vec![commit(0, 0, &[6000]), commit(1, 0, &[7000])];
        assert!(settled(commits(), &policy, 6 * DAY, &none).is_empty());
        let unfolded = Policy { fold_late: false, old_target_rows: 0, ..policy };
        assert_eq!(settled(commits(), &unfolded, 6 * DAY, &none).len(), 2);
    }

    /// A table gone quiet has what waits put together, late rows apart; and
    /// a file an earlier merge made is written again only with as many rows
    /// beside it as it holds.
    #[test]
    fn a_quiet_table_merges_what_waits_and_a_merged_file_only_when_it_doubles() {
        let policy = Policy { target_rows: 10_000, merge_factor: 10, max_merge_factor: 12, min_level_rows: 100, ..Policy::default() };
        let manifest = |n: usize| ManifestRef { path: format!("m{n}"), length: 0, sequence_number: n as i64, min_sequence_number: n as i64, added_snapshot_id: 0, added_files: 0, existing_files: 0, deleted_files: 0, added_rows: 0, existing_rows: 0, deleted_rows: 0, days: None };
        let live = |path: String, rows: u64, n: usize| LiveFile { path, rows, size: 1, min_ts_ns: n as i64, max_ts_ns: n as i64, sorted: true, day: None, index: None };
        // A commit of ingest: `files` files of `rows` rows each.
        let fresh = |n: usize, files: usize, rows: u64, late: bool| -> Commit {
            (manifest(n), Arc::new((0..files).map(|k| live(format!("s3://b/t/data/{}ab-{n:02}-{k:06}.parquet", if late { "late-" } else { "" }), rows, n)).collect()))
        };
        // What a merge left: one file, named as merges name theirs.
        let merged = |n: usize, rows: u64| -> Commit { (manifest(n), Arc::new(vec![live(format!("s3://b/t/data/m-{:032x}.parquet", n), rows, n)])) };
        let merges = |commits: Vec<Commit>, what: Waiting| -> Vec<Vec<String>> {
            let mut tasks: Vec<Vec<String>> = plan(commits, &policy, what).into_iter().map(|task| task.manifests.iter().map(|(m, _)| m.path.clone()).collect()).collect();
            tasks.sort();
            tasks
        };
        let named = |these: &[usize]| these.iter().map(|n| format!("m{n}")).collect::<Vec<String>>();
        assert!(was_merged("s3://b/t/data/m-0123456789abcdef0123456789abcdef.parquet") && was_merged("data/late-m-0123456789abcdef0123456789abcdef.parquet"));
        assert!(was_merged("late-m-0123456789abcdef0123456789abcdef-full.parquet") && !was_merged("m-0123456789abcdef0123456789abcdef-half.parquet"));
        assert!(!was_merged("s3://b/t/data/m-01-000001.parquet") && !was_merged("data/ab-00-000001.parquet") && !was_merged("m-0123456789abcdef0123456789abcdeg.parquet"));

        // Three commits wait while rows arrive, with two of late rows. Quiet,
        // each kind is put together by itself.
        let tail = || vec![fresh(0, 4, 25, false), fresh(1, 2, 10, true), fresh(2, 4, 25, false), fresh(3, 3, 10, true), fresh(4, 1, 25, false)];
        assert!(merges(tail(), Waiting::Wait).is_empty());
        assert_eq!(merges(tail(), Waiting::Settle), vec![named(&[0, 2, 4]), named(&[1, 3])]);
        // One file alone is not copied.
        assert!(merges(vec![fresh(0, 1, 25, false), fresh(1, 1, 10, true)], Waiting::Settle).is_empty());

        // A merged file of 400 rows and 100 fresh ones: the fresh are put
        // together and the file is left, where a table at rest would have
        // both in one.
        let trickle = |rows: u64| vec![merged(0, 400), fresh(1, 2, rows / 4, false), fresh(2, 2, rows / 4, false)];
        assert_eq!(merges(trickle(100), Waiting::Settle), vec![named(&[1, 2])]);
        assert_eq!(merges(trickle(100), Waiting::All), vec![named(&[0, 1, 2])]);
        // With 400 fresh rows the file is written again, twice its size.
        assert_eq!(merges(trickle(400), Waiting::Settle), vec![named(&[0, 1, 2])]);
        // Smaller merged files go in first, and count towards a larger one:
        // 100 fresh rows take the files of 100 and of 200 with them, and
        // those 400 the file of 400, but not the one of 2000.
        let pile = vec![merged(0, 2000), merged(1, 400), merged(2, 200), merged(3, 100), fresh(4, 4, 25, false)];
        assert_eq!(merges(pile, Waiting::Settle), vec![named(&[1, 2, 3, 4])]);
        // Merged files alone, however many, are left as they are.
        assert!(merges(vec![merged(0, 400), merged(1, 200), merged(2, 100)], Waiting::Settle).is_empty());
    }

    #[test]
    fn commits_are_put_together_as_quickwit_puts_splits() {
        let policy = Policy { target_rows: 10_000, merge_factor: 10, max_merge_factor: 12, min_level_rows: 100, ..Policy::default() };
        let commit = |n: usize, files: usize, rows: u64| -> Commit {
            let manifest = ManifestRef { path: format!("m{n}"), length: 0, sequence_number: n as i64, min_sequence_number: n as i64, added_snapshot_id: 0, added_files: 0, existing_files: 0, deleted_files: 0, added_rows: 0, existing_rows: 0, deleted_rows: 0, days: None };
            (manifest, Arc::new((0..files).map(|k| LiveFile { path: format!("c{n}-{k}"), rows, size: 1, min_ts_ns: n as i64, max_ts_ns: n as i64, sorted: true, day: None, index: None }).collect()))
        };
        let merges = |commits: Vec<Commit>, leftovers: bool| -> Vec<(Vec<String>, usize)> {
            let mut tasks: Vec<(Vec<String>, usize)> = plan(commits, &policy, if leftovers { Waiting::All } else { Waiting::Wait }).into_iter().map(|task| (task.manifests.iter().map(|(m, _)| m.path.clone()).collect(), task.outputs.len())).collect();
            tasks.sort();
            tasks
        };
        let named = |range: std::ops::Range<usize>| range.map(|n| format!("m{n}")).collect::<Vec<String>>();

        // Fast ingest: a commit holds twice the target in forty files, and
        // each is merged by itself into two, the newest with the others.
        let fast = merges((0..3).map(|n| commit(n, 40, 550)).collect(), false);
        assert_eq!(fast, vec![(named(0..1), 2), (named(1..2), 2), (named(2..3), 2)]);

        // Slow ingest: commits of a hundred rows wait until there are ten,
        // and at most twelve go into one merge, the oldest ones.
        assert!(merges((0..9).map(|n| commit(n, 4, 25)).collect(), false).is_empty());
        assert_eq!(merges((0..10).map(|n| commit(n, 4, 25)).collect(), false), vec![(named(0..10), 1)]);
        assert_eq!(merges((0..13).map(|n| commit(n, 4, 25)).collect(), false), vec![(named(0..12), 1)]);
        // Twenty-four are two merges of twelve.
        assert_eq!(merges((0..24).map(|n| commit(n, 4, 25)).collect(), false), vec![(named(0..12), 1), (named(12..24), 1)]);

        // What a merge made is of another level than fresh commits: ten
        // fresh ones are merged without it, and it waits for nine like it.
        let mut levels: Vec<Commit> = vec![commit(0, 1, 1200)];
        levels.extend((1..10).map(|n| commit(n, 4, 25)));
        assert!(merges(levels.clone(), false).is_empty());
        levels.push(commit(10, 4, 25));
        assert_eq!(merges(levels, false), vec![(named(1..11), 1)]);

        // Rows that reach the target do not wait for ten commits.
        let large = |count: usize| (0..count).map(|n| commit(n, 3, 1000)).collect::<Vec<Commit>>();
        assert!(merges(large(3), false).is_empty());
        assert_eq!(merges(large(4), false), vec![(named(0..4), 1)]);
        assert_eq!(merges(large(5), false), vec![(named(0..4), 1)]);
        // Asked to leave nothing small, the one left over is merged too.
        assert_eq!(merges(large(5), true), vec![(named(0..4), 1), (named(4..5), 1)]);
        // But not a commit of one file, which a merge would only copy.
        let mut single = large(4);
        single.push(commit(4, 1, 1000));
        assert_eq!(merges(single, true), vec![(named(0..4), 1)]);

        // A commit with a file of half the target or more is done, and an
        // empty one has nothing: neither is merged nor counted.
        let mut done: Vec<Commit> = vec![commit(0, 2, 5000), commit(1, 0, 0)];
        done.extend((2..11).map(|n| commit(n, 4, 25)));
        assert!(merges(done.clone(), false).is_empty());
        done.push(commit(11, 4, 25));
        assert_eq!(merges(done, false), vec![(named(2..12), 1)]);
    }

    #[tokio::test]
    async fn a_table_is_merged_in_place_and_reads_the_same() {
        let dir = std::env::temp_dir().join(format!("siglake-merge-{}", uuid::Uuid::now_v7().simple()));
        let spec: SinkSpec = format!("file://{}", dir.display()).parse().unwrap();
        let store = Store::open(&spec, "us-west-2").unwrap().unwrap();
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        // Three commits of two files each.
        let mut expected = Vec::new();
        for commit in 0..3usize {
            let mut files = Vec::new();
            for worker in 0..2usize {
                let batch = batch(commit * 2000 + worker * 1000, 1000);
                expected.push(batch.clone());
                let source = source(&batch, "time-buckets,group-counts,seg3");
                let name = format!("{commit}-{worker}");
                let (data, index) = (format!("data/{name}.parquet"), format!("index/{name}.puffin"));
                store.store.put(&store.key(&data), source.data.clone().into()).await.unwrap();
                let sidecar = source.index.clone().unwrap();
                store.store.put(&store.key(&index), sidecar.clone().into()).await.unwrap();
                files.push(DataFile {
                    path: store.url_for(&data),
                    size: source.data.len() as u64,
                    rows: 1000,
                    min_ts_ns: source.file.min_ts_ns,
                    max_ts_ns: source.file.max_ts_ns,
                    sorted: true,
                    day: None,
                    stats: None,
                    index: Some(IndexFile { path: store.url_for(&index), size: sidecar.len() as u64, tail: crate::index::index_tail(&sidecar) }),
                    index_blob: None,
                });
            }
            table.append(&files, None).await.unwrap();
        }
        let args = MergeArgs { table: spec, region: "us-west-2".to_string(), shape: Shape::Otel, partition: Partition::None, target_rows: 4000, merge_factor: 10, max_merge_factor: 12, min_level_rows: 100_000, old_target_rows: 0, old_after_secs: 86_400.0, max_file_gib: 0.0, no_leftovers: false, jobs: 2, fetches: 4, no_column_stats: false, dry_run: false, threads: None };
        let report = merge_table(store.clone(), &args).await.unwrap();
        assert_eq!((report["files_before"].as_u64(), report["files"].as_u64(), report["rows"].as_u64()), (Some(6), Some(2), Some(6000)), "{report}");

        // A reader sees the merged files and nothing else, with every row.
        let snapshot = crate::iceberg::read_snapshot(&store, Shape::Otel).await.unwrap().unwrap();
        assert_eq!((snapshot.rows, snapshot.files.len()), (6000, 2));
        let mut read = Vec::new();
        for file in &snapshot.files {
            assert!(!file.sorted && file.index.is_some());
            let relative = file.path.strip_prefix(store.url.trim_end_matches('/')).unwrap().trim_start_matches('/');
            let bytes = store.store.get(&store.key(relative)).await.unwrap().bytes().await.unwrap();
            let reader = ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap().with_batch_size(100_000).build().unwrap();
            read.extend(reader.collect::<Result<Vec<RecordBatch>, _>>().unwrap());
        }
        let (mut found, mut wanted) = (bodies(&read), bodies(&expected));
        found.sort();
        wanted.sort();
        assert_eq!(found, wanted);
        // Nothing small is left: a second pass has nothing to do.
        let again = merge_table(store.clone(), &args).await.unwrap();
        assert_eq!(again["merged"], json!(false), "{again}");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// What a server does once its ingest is quiet: the commits its policy
    /// would have wait are merged into one file, and that file is written
    /// again only when as many new rows wait beside it as it holds.
    #[tokio::test]
    async fn a_quiet_server_merges_what_its_policy_would_have_wait() {
        use crate::merger::{MergeConfig, Merger};
        let dir = std::env::temp_dir().join(format!("siglake-quiet-{}", uuid::Uuid::now_v7().simple()));
        let spec: SinkSpec = format!("file://{}", dir.display()).parse().unwrap();
        let store = Store::open(&spec, "us-west-2").unwrap().unwrap();
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        let mut expected = Vec::new();
        // The files of commits of two files each, of `rows` rows a file.
        let mut next = 0usize;
        let mut commits = |count: usize, rows: usize, expected: &mut Vec<RecordBatch>| -> Vec<Vec<(String, String, Source)>> {
            (0..count)
                .map(|_| {
                    (0..2)
                        .map(|_| {
                            let batch = batch(next * 10_000, rows);
                            expected.push(batch.clone());
                            let name = format!("ab-00-{next:06}");
                            next += 1;
                            (format!("data/{name}.parquet"), format!("index/{name}.puffin"), source(&batch, "time-buckets,group-counts,seg3"))
                        })
                        .collect()
                })
                .collect()
        };
        async fn append(store: &Store, table: &mut Table, commits: Vec<Vec<(String, String, Source)>>) {
            for commit in commits {
                let mut files = Vec::new();
                for (data, index, source) in commit {
                    store.store.put(&store.key(&data), source.data.clone().into()).await.unwrap();
                    let sidecar = source.index.clone().unwrap();
                    store.store.put(&store.key(&index), sidecar.clone().into()).await.unwrap();
                    files.push(DataFile {
                        path: store.url_for(&data),
                        size: source.data.len() as u64,
                        rows: source.file.rows,
                        min_ts_ns: source.file.min_ts_ns,
                        max_ts_ns: source.file.max_ts_ns,
                        sorted: true,
                        day: None,
                        stats: None,
                        index: Some(IndexFile { path: store.url_for(&index), size: sidecar.len() as u64, tail: crate::index::index_tail(&sidecar) }),
                        index_blob: None,
                    });
                }
                table.append(&files, None).await.unwrap();
            }
        }
        async fn rows_of_files(table: &mut Table) -> Vec<(u64, bool)> {
            let mut files: Vec<(u64, bool)> = table.list_files().await.unwrap().iter().flat_map(|files| files.iter().map(|f| (f.rows, was_merged(&f.path)))).collect();
            files.sort();
            files
        }
        let policy = Policy { target_rows: 100_000, merge_factor: 10, max_merge_factor: 12, min_level_rows: 100, ..Policy::default() };
        let cfg = MergeConfig { policy, jobs: 1, old_jobs: 1, fetches: 4, keep_bytes: 0, left_after: None, quiet: Some(std::time::Duration::from_secs(30)), runtime: tokio::runtime::Handle::current(), fold: None };
        let mut merger = Merger::new(cfg, store.clone(), Shape::Otel, false, Arc::new(crate::metrics::Metrics::default()), None);

        // Three commits of two files: while rows arrive they wait for more.
        append(&store, &mut table, commits(3, 1000, &mut expected)).await;
        merger.plan(&mut table).await;
        assert!(merger.idle());
        // Quiet, the six files become one, and then there is no more to do.
        assert_eq!(merger.plan_quiet(&mut table).await, Some(true));
        merger.drain(&mut table).await;
        assert_eq!(rows_of_files(&mut table).await, [(6000, true)]);
        assert_eq!(merger.plan_quiet(&mut table).await, Some(false));

        // A trickle of 2000 rows, and quiet again: its two files become one
        // and the file of 6000 is not written again.
        append(&store, &mut table, commits(1, 1000, &mut expected)).await;
        assert_eq!(merger.plan_quiet(&mut table).await, Some(true));
        merger.drain(&mut table).await;
        assert_eq!(rows_of_files(&mut table).await, [(2000, true), (6000, true)]);
        assert_eq!(merger.plan_quiet(&mut table).await, Some(false));

        // 4000 more: with the file of 2000 they hold 6000, as many as the
        // large one, and all of it becomes one file.
        append(&store, &mut table, commits(1, 2000, &mut expected)).await;
        assert_eq!(merger.plan_quiet(&mut table).await, Some(true));
        merger.drain(&mut table).await;
        assert_eq!(rows_of_files(&mut table).await, [(12_000, true)]);

        // Every row is there once.
        let snapshot = crate::iceberg::read_snapshot(&store, Shape::Otel).await.unwrap().unwrap();
        assert_eq!((snapshot.rows, snapshot.files.len()), (12_000, 1));
        let mut read = Vec::new();
        for file in &snapshot.files {
            let relative = file.path.strip_prefix(store.url.trim_end_matches('/')).unwrap().trim_start_matches('/');
            let bytes = store.store.get(&store.key(relative)).await.unwrap().bytes().await.unwrap();
            let reader = ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap().with_batch_size(100_000).build().unwrap();
            read.extend(reader.collect::<Result<Vec<RecordBatch>, _>>().unwrap());
        }
        let (mut found, mut wanted) = (bodies(&read), bodies(&expected));
        found.sort();
        wanted.sort();
        assert_eq!(found, wanted);
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A merge that only a table gone quiet makes, of commits its policy
    /// would have wait, is the same merge again each time it fails. The
    /// plans in between, of the table as one where rows arrive, take none
    /// of its commits; what is remembered of it they keep all the same,
    /// since the quiet table's plan still takes them. So it waits longer
    /// each time and its failures are counted on. Forgotten by those
    /// plans, it was begun as new for as long as the table was quiet,
    /// every half second, and never said to be past mending by a wait.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_merge_of_a_quiet_table_that_fails_is_the_same_merge_again() {
        use crate::merger::{MergeConfig, Merger};
        let dir = std::env::temp_dir().join(format!("siglake-quiet-fails-{}", uuid::Uuid::now_v7().simple()));
        let spec: SinkSpec = format!("file://{}", dir.display()).parse().unwrap();
        let store = Store::open(&spec, "us-west-2").unwrap().unwrap();
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        // Three commits of one small file each, and none of the files is
        // there: while rows arrive they wait for more, and the merge a
        // quiet table makes of them fails.
        for commit in 0..3i64 {
            let file = DataFile { path: store.url_for(&format!("data/gone-{commit}.parquet")), size: 4096, rows: 1000, min_ts_ns: commit * 1_000_000_000, max_ts_ns: commit * 1_000_000_000 + 999, sorted: true, day: None, stats: None, index: None, index_blob: None };
            table.append(&[file], None).await.unwrap();
        }
        let policy = Policy { target_rows: 100_000, merge_factor: 10, max_merge_factor: 12, min_level_rows: 100, ..Policy::default() };
        let cfg = MergeConfig { policy, jobs: 1, old_jobs: 1, fetches: 4, keep_bytes: 0, left_after: None, quiet: Some(std::time::Duration::from_secs(30)), runtime: tokio::runtime::Handle::current(), fold: None };
        let mut merger = Merger::new(cfg, store.clone(), Shape::Otel, false, Arc::new(crate::metrics::Metrics::default()), None);
        merger.plan(&mut table).await;
        assert!(merger.idle());
        for failures in 1..=4u32 {
            assert_eq!(merger.plan_quiet(&mut table).await, Some(true), "before failure {failures}");
            merger.drain_all(&mut table).await;
            assert_eq!(merger.failing(), vec![(failures, failures)]);
            // Its wait over, a plan that takes none of its commits keeps
            // what is remembered of it.
            tokio::time::sleep(merger.waits() + std::time::Duration::from_millis(5)).await;
            merger.plan(&mut table).await;
            assert!(merger.idle(), "commits that wait for more were made a merge of");
            assert_eq!(merger.failing(), vec![(failures, failures)], "a plan that takes none of its commits forgot the merge");
        }
        std::fs::remove_dir_all(&dir).ok();
    }

    /// Merged files of days long past are put together into larger ones in
    /// the order of their rows' times, the newest day's are left as they
    /// are, late rows stay apart, and a file so made is not taken again.
    #[test]
    fn the_commits_no_merge_takes_again_are_told_and_a_gathered_manifest_is_left_alone() {
        let policy = Policy { target_rows: 10_000, merge_factor: 10, max_merge_factor: 12, min_level_rows: 100, old_target_rows: 40_000, old_after_ns: 1000, fold_late: false, max_file_bytes: 0 };
        let file = |at: i64, rows: u64| LiveFile { path: format!("s3://b/t/data/m-{at:032x}.parquet"), rows, size: 1, min_ts_ns: at, max_ts_ns: at, sorted: false, day: None, index: None };
        let manifest = |name: &str| ManifestRef { path: name.to_string(), length: 0, sequence_number: 0, min_sequence_number: 0, added_snapshot_id: 0, added_files: 0, existing_files: 0, deleted_files: 0, added_rows: 0, existing_rows: 0, deleted_rows: 0, days: None };
        let commit = |name: &str, at: i64, rows: u64| -> Commit { (manifest(name), Arc::new(vec![file(at, rows)])) };
        let names = |tasks: &[Task]| -> Vec<Vec<String>> { tasks.iter().map(|task| task.manifests.iter().map(|(m, _)| m.path.clone()).collect()).collect() };
        let told = |commits: &[Commit], policy: &Policy| -> Vec<String> { settled(commits.to_vec(), policy, newest_ns(commits), &HashSet::new()).into_iter().map(|m| m.path).collect() };
        // In the order of their rows' times: a file put together before, one
        // left beside it, another put together, three that wait for a
        // fourth; and of the newest day a commit that waits to be merged
        // and a large file.
        let commits = vec![commit("m00", 0, 40_000), commit("m01", 1, 10_000), commit("m02", 2, 40_000), commit("m03", 3, 10_000), commit("m04", 4, 10_000), commit("m05", 5, 10_000), commit("m06", 6000, 100), commit("m07", 6001, 40_000)];
        // The large files are settled whatever their age, and so is the
        // one between two of them that are old. The three that wait may
        // yet be joined by a fourth: what ends their run is not old.
        assert_eq!(told(&commits, &policy), ["m00", "m01", "m02", "m07"]);
        // Once it is, nothing comes between, and they are settled too.
        let later: Vec<Commit> = commits.iter().cloned().chain([commit("m08", 9000, 40_000)]).collect();
        assert_eq!(told(&later, &policy), ["m00", "m01", "m02", "m03", "m04", "m05", "m07", "m08"]);
        // A commit a merge is reading is none of them.
        let busy: HashSet<String> = ["m01".to_string()].into();
        assert_eq!(settled(commits.clone(), &policy, newest_ns(&commits), &busy).into_iter().map(|m| m.path).collect::<Vec<_>>(), ["m00", "m02", "m07"]);
        // Where files of days long past are not put together, every commit
        // that is not small is settled.
        assert_eq!(told(&commits, &Policy { old_target_rows: 0, ..policy }), ["m00", "m01", "m02", "m03", "m04", "m05", "m07"]);

        // The first three gathered into one manifest: no plan takes it or
        // any file of it, whatever is to wait, and nothing of it is told
        // again.
        let gathered: Commit = (manifest("s3://b/t/metadata/0-0000-g0.avro"), Arc::new(vec![file(0, 40_000), file(1, 10_000), file(2, 40_000)]));
        let after: Vec<Commit> = [gathered].into_iter().chain(commits[3..].iter().cloned()).collect();
        assert!(plan(after.clone(), &policy, Waiting::Wait).is_empty());
        assert_eq!(names(&plan(after.clone(), &policy, Waiting::All)), [["m03", "m04", "m05"]]);
        assert_eq!(told(&after, &policy), ["m07"]);
        assert_eq!(told(&after, &Policy { old_target_rows: 0, ..policy }), ["m03", "m04", "m05", "m07"]);

        // A file of a gathered manifest between files that wait ends the
        // run before it, as the commit it came from did: the four around
        // it are not put together across it. The two before it are
        // settled, with something old that stays where it is after them;
        // the two after it wait for the files that are not old yet.
        let around = vec![commit("a", 1, 10_000), commit("b", 2, 10_000), commit("c", 4, 10_000), commit("d", 5, 10_000), commit("e", 6000, 10_000)];
        assert_eq!(names(&plan(around.clone(), &policy, Waiting::Wait)), [["a", "b", "c", "d"]]);
        let wall: Commit = (manifest("s3://b/t/metadata/1-0000-g0.avro"), Arc::new(vec![file(3, 40_000)]));
        let around: Vec<Commit> = around.into_iter().chain([wall]).collect();
        assert!(plan(around.clone(), &policy, Waiting::Wait).is_empty());
        assert_eq!(names(&plan(around.clone(), &policy, Waiting::All)), [["a", "b"], ["c", "d"]]);
        assert_eq!(told(&around, &policy), ["a", "b"]);
    }

    #[test]
    fn old_files_are_put_together_and_the_newest_day_is_left() {
        let policy = Policy { target_rows: 10_000, merge_factor: 10, max_merge_factor: 12, min_level_rows: 100, old_target_rows: 40_000, old_after_ns: 1000, fold_late: false, max_file_bytes: 0 };
        // A commit of one file of `rows` rows, all of the time `at`.
        let commit = |n: usize, at: i64, rows: u64, late: bool| -> Commit {
            let manifest = ManifestRef { path: format!("m{n:02}"), length: 0, sequence_number: n as i64, min_sequence_number: n as i64, added_snapshot_id: 0, added_files: 0, existing_files: 0, deleted_files: 0, added_rows: 100, existing_rows: 0, deleted_rows: 0, days: None };
            let path = format!("s3://b/t/data/{}m-{n:032x}.parquet", if late { "late-" } else { "" });
            (manifest, Arc::new(vec![LiveFile { path, rows, size: 1, min_ts_ns: at, max_ts_ns: at, sorted: false, day: None, index: None }]))
        };
        let names = |tasks: &[Task]| -> Vec<Vec<String>> { tasks.iter().map(|task| task.manifests.iter().map(|(m, _)| m.path.clone()).collect()).collect() };
        // Ten files of old times, given newest first, and two of the newest day.
        let mut commits: Vec<Commit> = (0..10).rev().map(|n| commit(n, n as i64, 10_000, false)).collect();
        commits.extend([commit(10, 5000, 10_000, false), commit(11, 6000, 10_000, false)]);
        let tasks = plan(commits.clone(), &policy, Waiting::Wait);
        assert_eq!(names(&tasks), [["m00", "m01", "m02", "m03"], ["m04", "m05", "m06", "m07"]]);
        for task in &tasks {
            assert!(task.old);
            assert_eq!(task.outputs.len(), 1);
            assert_eq!(task.outputs[0].iter().map(|f| f.rows).sum::<u64>(), 40_000);
            assert!(task.outputs[0].windows(2).all(|pair| pair[0].min_ts_ns <= pair[1].min_ts_ns));
        }
        // A quiet server has the two left over wait as well; the command
        // that leaves nothing waiting puts them together.
        assert_eq!(names(&plan(commits.clone(), &policy, Waiting::Settle)).len(), 2);
        let all = plan(commits.clone(), &policy, Waiting::All);
        assert_eq!(names(&all), [vec!["m00", "m01", "m02", "m03"], vec!["m04", "m05", "m06", "m07"], vec!["m08", "m09"]]);
        // Beside a table whose newest row is no later than theirs, none is old.
        assert!(plan_at(commits.clone(), &policy, Waiting::Wait, 9).is_empty());
        // Never, when there is no target for old files.
        assert!(plan(commits.clone(), &Policy { old_target_rows: 0, ..policy }, Waiting::All).is_empty());
        // A file a merge of old files made is not taken again.
        let made: Vec<Commit> = (0..4).map(|n| commit(n, n as i64, 40_000, false)).chain([commit(9, 6000, 10_000, false)]).collect();
        assert!(plan(made, &policy, Waiting::All).is_empty());
        // A file left between two that were put together before it came
        // is not put with the files that wait weeks after it.
        let mut left: Vec<Commit> = vec![commit(0, 0, 40_000, false), commit(1, 1, 10_000, false), commit(2, 2, 40_000, false)];
        left.extend((3..7).map(|n| commit(n, n as i64, 10_000, false)));
        left.push(commit(7, 6000, 10_000, false));
        assert_eq!(names(&plan(left.clone(), &policy, Waiting::Wait)), [["m03", "m04", "m05", "m06"]]);
        assert_eq!(names(&plan(left, &policy, Waiting::All)), [["m03", "m04", "m05", "m06"]]);
        // Late rows' files are put together with late rows' files only.
        let mut mixed: Vec<Commit> = (0..4).map(|n| commit(n, n as i64, 10_000, false)).collect();
        mixed.extend((4..8).map(|n| commit(n, n as i64, 10_000, true)));
        mixed.push(commit(8, 6000, 10_000, false));
        assert_eq!(names(&plan(mixed, &policy, Waiting::Wait)), [["m00", "m01", "m02", "m03"], ["m04", "m05", "m06", "m07"]]);
        // A commit that holds a late rows' file beside another is left as
        // it is, wherever the late file's times place it, and ends the run.
        let both = |n: usize, at: i64| -> Commit {
            let (manifest, files) = commit(n, at, 10_000, false);
            let mut files = files.as_ref().clone();
            files.push(LiveFile { path: format!("s3://b/t/data/late-m-{n:032x}.parquet"), rows: 10_000, size: 1, min_ts_ns: 0, max_ts_ns: at, sorted: false, day: None, index: None });
            (manifest, Arc::new(files))
        };
        let mut beside: Vec<Commit> = (0..3).map(|n| commit(n, n as i64, 10_000, false)).collect();
        beside.push(both(3, 3));
        beside.extend((4..8).map(|n| commit(n, n as i64, 10_000, false)));
        beside.push(commit(8, 6000, 10_000, false));
        assert_eq!(names(&plan(beside.clone(), &policy, Waiting::Wait)), [["m01", "m02", "m04", "m05"]]);
        assert_eq!(names(&plan(beside, &policy, Waiting::All)), [vec!["m01", "m02", "m04", "m05"], vec!["m06", "m07"]]);
        // A commit a merge is reading is not planned again and ends the
        // run before it: with the first four under way the next plan gives
        // the four after them.
        let under_way = |names: &[&str]| -> HashSet<String> { names.iter().map(|name| name.to_string()).collect() };
        let first = under_way(&["m00", "m01", "m02", "m03"]);
        assert_eq!(names(&plan_but(commits.clone(), &policy, Waiting::Wait, newest_ns(&commits), i64::MIN, &first)), [["m04", "m05", "m06", "m07"]]);
        assert_eq!(names(&plan_but(commits.clone(), &policy, Waiting::All, newest_ns(&commits), i64::MIN, &first)), [vec!["m04", "m05", "m06", "m07"], vec!["m08", "m09"]]);
        // One busy commit in the middle: what lies on either side of it
        // is not put together across it.
        assert_eq!(names(&plan_but(commits.clone(), &policy, Waiting::Wait, newest_ns(&commits), i64::MIN, &under_way(&["m03"]))), [["m04", "m05", "m06", "m07"]]);
        assert_eq!(names(&plan_but(commits.clone(), &policy, Waiting::Wait, newest_ns(&commits), i64::MIN, &under_way(&["m00", "m01", "m02", "m03", "m05"]))), [["m06", "m07", "m08", "m09"]]);
    }

    /// A file leaves out the maps of typed values none of its rows has,
    /// and the file made of several has each map that one of them has:
    /// the rows of a source without it have none.
    #[test]
    fn sources_that_left_other_maps_of_typed_values_out_are_put_together() {
        let set = "time-buckets,group-counts,seg3,positions,fields,minutes";
        // No row with a typed value; every other row with a number; every
        // row with a number and every third with a boolean; and booleans
        // alone.
        let batches = [typed_batch(0, 3000, 0, 0), typed_batch(3000, 3000, 2, 0), typed_batch(6000, 3000, 1, 3), typed_batch(9000, 3000, 0, 3)];
        let sources: Vec<Source> = batches.iter().map(|batch| source_of_groups(batch, set, 1000)).collect();
        let read = |data: &Bytes| -> RecordBatch {
            let batches: Vec<RecordBatch> = ParquetRecordBatchReaderBuilder::try_new(data.clone()).unwrap().with_batch_size(100_000).build().unwrap().map(|batch| batch.unwrap()).collect();
            arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap()
        };
        let typed = |rows: &RecordBatch| -> Vec<(String, usize)> {
            rows.schema().fields().iter().zip(rows.columns()).filter(|(field, _)| crate::batch::typed_base(field.name()).is_some()).map(|(field, column)| (field.name().clone(), column.null_count())).collect()
        };
        let named = |maps: &[(&str, usize)]| -> Vec<(String, usize)> { maps.iter().map(|(name, nulls)| (name.to_string(), *nulls)).collect() };
        // Each source has the maps its rows have, a row without one none.
        assert_eq!(typed(&read(&sources[0].data)), []);
        assert_eq!(typed(&read(&sources[1].data)), named(&[("log_attributes_int", 1500)]));
        assert_eq!(typed(&read(&sources[2].data)), named(&[("log_attributes_int", 0), ("log_attributes_bool", 2000)]));
        assert_eq!(typed(&read(&sources[3].data)), named(&[("log_attributes_bool", 2000)]));

        // Whichever source is first, whether one has every map or none
        // has, and whether row groups are copied or written again.
        for order in [vec![0usize, 1, 2], vec![2, 1, 0], vec![1, 3], vec![3, 0, 1], vec![0, 0], vec![1, 1]] {
            let of: Vec<Source> = order.iter().map(|&s| Source { file: sources[s].file.clone(), data: sources[s].data.clone(), index: sources[s].index.clone() }).collect();
            let numbers = order.iter().any(|&s| s == 1 || s == 2);
            let truths = order.iter().any(|&s| s >= 2);
            for together in [Together::NONE, Together::by_rows(2000, 3000)] {
                let built = build_as(&of, Shape::Otel, together).unwrap();
                let said = format!("sources {order:?}, small under {}", together.small_rows);
                assert_eq!(built.again_rows, if together.small_rows == 0 { 0 } else { 3000 * order.len() as u64 }, "{said}");
                let merged = read(&built.data);
                assert_eq!(typed(&merged).iter().map(|(name, _)| name.as_str()).collect::<Vec<_>>(), [("log_attributes_int", numbers), ("log_attributes_bool", truths)].iter().filter(|(_, held)| *held).map(|(name, _)| *name).collect::<Vec<_>>(), "{said}");
                // The rows are the sources' rows in their order, each with
                // the maps it had.
                let own: Vec<RecordBatch> = order.iter().map(|&s| crate::batch::with_typed(&read(&sources[s].data), &merged.schema()).unwrap()).collect();
                assert_eq!(merged, arrow::compute::concat_batches(&merged.schema(), &own).unwrap(), "{said}");
                // And what the table is told of the file's columns is of
                // the columns it has: the keys of a map have the id after
                // the map's own.
                let stats = ColumnStats::from_footer(&built.metadata);
                for (id, held) in [(25, numbers), (31, truths), (28, false)] {
                    assert_eq!(stats.sizes.iter().any(|(of, _)| *of == id + 1), held, "{said}: the keys of the map with id {id}");
                    assert_eq!(stats.values.iter().any(|(of, values)| *of == id + 2 && *values >= merged.num_rows() as i64), held, "{said}: the values of the map with id {id}");
                }
            }
        }
    }

    /// `batch` with the attributes `of` gives each of its rows as the
    /// record's own.
    fn with_own(batch: &RecordBatch, of: impl Fn(usize) -> Vec<(&'static str, String)>) -> RecordBatch {
        use arrow::array::{ArrayBuilder, MapArray, StringBuilder, StructArray};
        let schema = batch.schema();
        let (at, field) = schema.column_with_name(col::LOG_ATTRIBUTES).unwrap();
        let arrow::datatypes::DataType::Map(entries, sorted) = field.data_type() else { unreachable!("a map") };
        let arrow::datatypes::DataType::Struct(parts) = entries.data_type() else { unreachable!("of entries") };
        let (mut keys, mut values, mut ends) = (StringBuilder::new(), StringBuilder::new(), vec![0i32]);
        for row in 0..batch.num_rows() {
            for (key, value) in of(row) {
                keys.append_value(key);
                values.append_value(value);
            }
            ends.push(keys.len() as i32);
        }
        let held = StructArray::try_new(parts.clone(), vec![Arc::new(keys.finish()) as arrow::array::ArrayRef, Arc::new(values.finish()) as arrow::array::ArrayRef], None).unwrap();
        let map = MapArray::try_new(entries.clone(), arrow::buffer::OffsetBuffer::new(arrow::buffer::ScalarBuffer::from(ends)), held, None, *sorted).unwrap();
        let mut columns = batch.columns().to_vec();
        columns[at] = Arc::new(map);
        RecordBatch::try_new(schema, columns).unwrap()
    }

    /// Text of `len` letters that says nothing twice, as a long value is.
    fn noise(seed: usize, len: usize) -> String {
        let mut x = (seed as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15);
        let mut text = String::with_capacity(len + 16);
        while text.len() < len {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            text.push_str(&format!("{x:016x}"));
        }
        text.truncate(len);
        text
    }

    /// Rows that each carry a long text among their attributes, under
    /// `long`, beside two short values and one that is long in every fifth
    /// row.
    fn long_batch(first: usize, rows: usize, long: &'static str) -> RecordBatch {
        with_own(&batch(first, rows), |row| {
            let i = first + row;
            vec![("model", format!("m{}", i % 3)), (long, noise(i, 420)), ("tool", format!("t{}", i % 5)), ("sometimes", if i % 5 == 0 { noise(i, 300) } else { "s".to_string() })]
        })
    }

    /// Rows that are due a copy and that no footer tells of
    /// ([`copy_told`]): each with one value just long among its
    /// attributes, under `prompt`, beside six of a letter or two.
    fn brief_batch(first: usize, rows: usize) -> RecordBatch {
        with_own(&batch(first, rows), |row| {
            let i = first + row;
            let mut entries = vec![("model", format!("m{}", i % 3)), ("prompt", noise(i, 300)), ("tool", format!("t{}", i % 5))];
            entries.extend(["a", "b", "c", "d"].map(|key| (key, format!("{}", i % 7))));
            entries
        })
    }

    /// The file a merge of `sources` writes that does about copies what
    /// `copying` says, tried once, and its footer.
    fn spliced_as(sources: &[Source], together: Together, copying: Copying) -> Result<(Bytes, ParquetMetaData)> {
        let footers: Vec<ParquetMetaData> = sources.iter().map(|source| footer_of(&source.data, "").unwrap()).collect();
        let footers: Vec<&ParquetMetaData> = footers.iter().collect();
        let paths: Vec<&str> = sources.iter().map(|_| "a").collect();
        let whole: Vec<Arc<Window>> = sources.iter().map(|source| Arc::new(Window::whole(source.data.clone()))).collect();
        let mut out = Vec::new();
        splice_into(&mut out, &footers, &paths, Shape::Otel, together, copying, &mut |source, _| Ok(whole[source].clone()))?;
        let out = Bytes::from(out);
        let footer = footer_of(&out, "")?;
        Ok((out, footer))
    }

    /// The entries of each row of the map `name` of `rows`.
    fn entries_of(rows: &RecordBatch, name: &str) -> Vec<Vec<(String, String)>> {
        let map = rows.column_by_name(name).unwrap().as_map();
        let (keys, values) = (map.keys().as_string::<i32>(), map.values().as_string::<i32>());
        map.value_offsets().windows(2).map(|row| (row[0] as usize..row[1] as usize).map(|entry| (keys.value(entry).to_string(), values.value(entry).to_string())).collect()).collect()
    }

    fn read_all(data: &Bytes) -> RecordBatch {
        let batches: Vec<RecordBatch> = ParquetRecordBatchReaderBuilder::try_new(data.clone()).unwrap().with_batch_size(100_000).build().unwrap().map(|batch| batch.unwrap()).collect();
        arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap()
    }

    /// The stored bytes of the column `name` of a file.
    fn stored_of(footer: &ParquetMetaData, name: &str) -> i64 {
        footer.row_groups().iter().flat_map(|group| group.columns()).filter(|column| column.column_path().parts()[0] == name).map(|column| column.compressed_size()).sum()
    }

    const SHORT: &str = "log_attributes_short";

    /// A file in which long values are most of what the records' own
    /// attributes hold keeps the short ones a second time, in a column
    /// that is none of the table's, and says under which keys a value was
    /// long. The map itself is written as it always was.
    #[test]
    fn a_file_keeps_its_short_attributes_a_second_time_where_long_ones_are_most() {
        let set = "time-buckets,group-counts,seg3,positions,fields,minutes";
        let rows = long_batch(0, 3000, "prompt");
        let (with, without) = (source_as(&rows, set, 1000, true), source_as(&rows, set, 1000, false));
        let (footer, old) = (footer_of(&with.data, "").unwrap(), footer_of(&without.data, "").unwrap());

        // The copy is the last column, with ids far above the table's.
        let columns = footer.file_metadata().schema().get_fields();
        let id = |name: &str| columns.iter().find(|column| column.name() == name).unwrap().get_basic_info().id();
        assert_eq!(columns.last().unwrap().name(), SHORT);
        assert_eq!((columns.len(), id(SHORT)), (old.file_metadata().schema().get_fields().len() + 1, crate::batch::SHORT_FIELD_IDS + id(col::LOG_ATTRIBUTES)));
        assert!(old.file_metadata().schema().get_fields().iter().all(|column| crate::batch::short_base(column.name()).is_none()));
        // The footer says what each row group's copy is without, and so
        // which keys are answered from it.
        let said = crate::parquet_out::short_footer(&footer).expect("what the copy is without");
        let copy = &said.maps[col::LOG_ATTRIBUTES];
        assert_eq!((copy.long_keys.clone(), copy.row_groups.clone()), (vec!["prompt".to_string(), "sometimes".to_string()], vec![Some(vec![0, 1]); 3]));
        assert!(copy.holds(0, ["model", "tool"]) && copy.holds(2, ["none"]) && !copy.holds(0, ["model", "prompt"]) && !copy.holds(1, ["sometimes"]) && !copy.holds(3, ["model"]));
        assert!(crate::parquet_out::short_footer(&old).is_none());

        // The table's columns read the same from both, and take the same
        // room: the copy is the rows' entries without the long ones.
        let (new_rows, old_rows) = (read_all(&with.data), read_all(&without.data));
        assert_eq!(new_rows.columns()[..old_rows.num_columns()], old_rows.columns()[..]);
        assert_eq!(entries_of(&new_rows, col::LOG_ATTRIBUTES), entries_of(&rows, col::LOG_ATTRIBUTES));
        let short: Vec<Vec<(String, String)>> = entries_of(&rows, col::LOG_ATTRIBUTES).into_iter().map(|row| row.into_iter().filter(|(_, value)| value.len() <= crate::batch::LONG_VALUE).collect()).collect();
        assert_eq!(entries_of(&new_rows, SHORT), short);
        assert!(short.iter().all(|row| row.len() >= 2) && short.iter().any(|row| row.len() == 3));
        assert_eq!(stored_of(&footer, col::LOG_ATTRIBUTES), stored_of(&old, col::LOG_ATTRIBUTES));
        assert!(stored_of(&footer, SHORT) > 0 && stored_of(&footer, SHORT) * 8 < stored_of(&footer, col::LOG_ATTRIBUTES), "{} of {}", stored_of(&footer, SHORT), stored_of(&footer, col::LOG_ATTRIBUTES));
        assert_eq!(with.data.len() as i64 - without.data.len() as i64 > 0, true);
        // What the table is told of the file's columns is the same: of the
        // copy, nothing.
        let (told, told_old) = (ColumnStats::from_footer(&footer), ColumnStats::from_footer(&old));
        assert_eq!((&told.sizes, &told.values, &told.nulls), (&told_old.sizes, &told_old.values, &told_old.nulls));
        assert!(told.sizes.iter().all(|(id, _)| *id < crate::batch::SHORT_FIELD_IDS));

        // No copy where nothing is long, and none where the short entries
        // are much of what the map holds: the file is as it always was.
        let much = with_own(&batch(0, 1000), |row| vec![("path", "p".repeat(200)), ("note", if row % 10 == 0 { "n".repeat(300) } else { "n".to_string() })]);
        for rows in [batch(0, 1000), with_own(&batch(0, 1000), |row| vec![("model", format!("m{}", row % 3))]), much] {
            let (with, without) = (source_as(&rows, set, 500, true), source_as(&rows, set, 500, false));
            assert!(with.data == without.data, "a file with no copy is the file a writer that makes none writes");
            assert!(crate::parquet_out::short_footer(&footer_of(&with.data, "").unwrap()).is_none());
        }
    }

    /// Files with a copy of the short attributes and files without one are
    /// put together: the file made of them has the copy's column, a row
    /// group copied says what its source said of it, and one written again
    /// has a copy made of its rows where all of them together are to have
    /// one, whichever files they are of.
    #[test]
    fn files_with_and_without_a_copy_of_the_short_attributes_are_put_together() {
        let set = "time-buckets,group-counts,seg3,positions,fields,minutes";
        // With a copy; as a writer that makes none wrote it; with a copy
        // that is without another key; as a writer that makes none wrote
        // it, its first thousand rows with nothing long; and rows with
        // nothing long and much that is short, which no writer gives a copy.
        let partly = with_own(&batch(9000, 3000), |row| {
            let i = 9000 + row;
            let mut own = vec![("model", format!("m{}", i % 3)), ("tool", format!("t{}", i % 5)), ("sometimes", if row >= 1000 && i % 5 == 0 { noise(i, 300) } else { "s".to_string() })];
            if row >= 1000 {
                own.insert(1, ("prompt", noise(i, 420)));
            }
            own
        });
        let much = with_own(&batch(12000, 3000), |row| vec![("model", format!("m{}", row % 3)), ("path", "p".repeat(200)), ("tool", format!("t{}", row % 5))]);
        let batches = [long_batch(0, 3000, "prompt"), long_batch(3000, 3000, "prompt"), long_batch(6000, 3000, "answer"), partly, much];
        let sources = [source_as(&batches[0], set, 1000, true), source_as(&batches[1], set, 1000, false), source_as(&batches[2], set, 1000, true), source_as(&batches[3], set, 1000, false), source_as(&batches[4], set, 1000, true)];
        let with_copy = [true, false, true, false, false];
        for (s, source) in sources.iter().enumerate() {
            assert_eq!(crate::parquet_out::short_footer(&footer_of(&source.data, "").unwrap()).is_some(), with_copy[s], "source {s}");
        }
        let keys = |s: usize| -> Option<Vec<&str>> { [Some(vec!["prompt", "sometimes"]), None, Some(vec!["answer", "sometimes"]), None, None][s].clone() };
        // Row groups copied, each source's written again as one, and all
        // of them written again as one.
        for together in [Together::NONE, Together::by_rows(2000, 3000), Together::by_rows(2000, 1 << 20)] {
            for order in [vec![0usize, 1], vec![1, 0], vec![0, 2], vec![2, 1, 0], vec![0, 0], vec![1, 1], vec![0, 3], vec![3, 0], vec![3, 3], vec![0, 4], vec![4, 3, 0], vec![4, 4]] {
                let said = format!("sources {order:?}, small under {}, full at {}", together.small_rows, together.rows);
                let of: Vec<Source> = order.iter().map(|&s| Source { file: sources[s].file.clone(), data: sources[s].data.clone(), index: sources[s].index.clone() }).collect();
                let built = build_as(&of, Shape::Otel, together).unwrap();
                let merged = read_all(&built.data);
                // The rows are the sources' in their order, whole.
                let own: Vec<RecordBatch> = order.iter().map(|&s| crate::batch::with_typed(&read_all(&sources[s].data), &merged.schema()).unwrap()).collect();
                let own = arrow::compute::concat_batches(&merged.schema(), &own).unwrap();
                let table: Vec<usize> = (0..merged.num_columns()).filter(|&c| merged.schema().field(c).name() != SHORT).collect();
                assert_eq!(merged.project(&table).unwrap(), own.project(&table).unwrap(), "{said}");
                // Copied, a row of a source without a copy has none in
                // the copy.
                if together.small_rows == 0 {
                    assert_eq!(merged, own, "{said}");
                }
                let wanted: Vec<RecordBatch> = order.iter().map(|&s| batches[s].clone()).collect();
                let wanted = entries_of(&arrow::compute::concat_batches(&batches[0].schema(), &wanted).unwrap(), col::LOG_ATTRIBUTES);
                assert_eq!(entries_of(&merged, col::LOG_ATTRIBUTES), wanted, "{said}");
                // A row group written again has a copy made of its rows,
                // whichever files they are of, where a value of theirs is
                // long and the short entries are at most a quarter of what
                // they all hold: it is without the keys of the long values.
                let made = |rows: std::ops::Range<usize>| -> Option<Vec<&str>> {
                    let (mut long, mut short, mut all) = (std::collections::BTreeSet::new(), 0usize, 0usize);
                    for (key, value) in wanted[rows].iter().flatten() {
                        all += key.len() + value.len();
                        match value.len() > crate::batch::LONG_VALUE {
                            true => drop(long.insert(key.as_str())),
                            false => short += key.len() + value.len(),
                        }
                    }
                    (!long.is_empty() && short * 4 <= all).then(|| long.into_iter().collect())
                };
                // What the footer says of each row group.
                let expected: Vec<Option<Vec<&str>>> = match (together.small_rows, together.rows) {
                    (0, _) => order.iter().flat_map(|&s| vec![keys(s); 3]).collect(),
                    (_, 3000) => (0..order.len()).map(|at| made(at * 3000..(at + 1) * 3000)).collect(),
                    _ => vec![made(0..order.len() * 3000)],
                };
                // The file has the copy's column where a source has it,
                // and where rows written again are given a copy: files of
                // a writer that made none have one from then on.
                let has_column = order.iter().any(|&s| with_copy[s]) || expected.iter().any(Option::is_some);
                assert_eq!(merged.column_by_name(SHORT).is_some(), has_column, "{said}");
                if together.small_rows > 0 {
                    assert_eq!(has_column, !matches!(order.as_slice(), [4, 4]), "{said}");
                }
                // The rows with nothing long are given a copy with the rows
                // beside them, and rows whose short entries are much are not.
                if together.small_rows > 0 && has_column {
                    let none = expected.iter().filter(|said| said.is_none()).count();
                    match (order.as_slice(), together.rows) {
                        ([0, 3] | [3, 0], _) | ([4, 3, 0], 3000) => assert_eq!(none, usize::from(order.contains(&4)), "{said}"),
                        ([0, 4], 3000) => assert_eq!(none, 1, "{said}"),
                        ([0, 4], _) => assert_eq!(none, expected.len(), "{said}"),
                        _ => {}
                    }
                }
                assert_eq!(built.metadata.num_row_groups(), expected.len(), "{said}");
                let told = crate::parquet_out::short_footer(&built.metadata);
                assert_eq!(told.is_some(), expected.iter().any(Option::is_some), "{said}");
                let copy = told.map(|mut told| told.maps.remove(col::LOG_ATTRIBUTES).unwrap());
                let short = merged.column_by_name(SHORT).map(|_| entries_of(&merged, SHORT));
                let mut first = 0;
                for (g, expected) in expected.iter().enumerate() {
                    let rows = first..first + built.metadata.row_group(g).num_rows() as usize;
                    first = rows.end;
                    let long_in = copy.as_ref().and_then(|copy| copy.row_groups[g].as_ref().map(|long| {
                        let mut long: Vec<&str> = long.iter().map(|at| copy.long_keys[*at as usize].as_str()).collect();
                        long.sort_unstable();
                        long
                    }));
                    assert_eq!(&long_in, expected, "{said}: row group {g}");
                    let Some(long_in) = long_in else { continue };
                    // Where it has a copy, the copy holds every entry that
                    // is not long, and every long one is under a key said.
                    let short = short.as_ref().expect("the copy's column");
                    for row in rows {
                        let (kept, long): (Vec<_>, Vec<_>) = wanted[row].iter().cloned().partition(|(_, value)| value.len() <= crate::batch::LONG_VALUE);
                        assert_eq!(short[row], kept, "{said}: row {row}");
                        assert!(long.iter().all(|(key, _)| long_in.contains(&key.as_str())), "{said}: row {row}");
                    }
                    let copy = copy.as_ref().unwrap();
                    assert!(copy.holds(g, ["model", "tool"]) && !copy.holds(g, ["sometimes"]), "{said}");
                }
                // And the table is told nothing of the copy.
                assert!(ColumnStats::from_footer(&built.metadata).sizes.iter().all(|(id, _)| *id < crate::batch::SHORT_FIELD_IDS), "{said}");
            }
        }
    }

    /// Spans and data points are merged with the copy of their own short
    /// attributes as log records are: a row group copied keeps what its
    /// file had, and one written again has a copy of all its rows,
    /// whether their files had one or not.
    #[test]
    fn spans_and_data_points_are_merged_with_the_copy_of_their_own_attributes() {
        let again = Together::by_rows(2000, 3000);
        for (shape, batch) in [(Shape::Traces, crate::spangen::generated(6_000, 5)), (Shape::Metrics, crate::pointgen::generated(6_000, 3).0)] {
            let own = crate::batch::own_attributes(shape).unwrap();
            let short = crate::batch::short_name(own);
            let long = crate::batch::with_entries(&batch, own, |row| vec![("model", format!("m{}", row % 3)), ("messages", crate::batch::noise(row, 900)), ("tool", format!("t{}", row % 5))]);
            let halves = [long.slice(0, 3000), long.slice(3000, long.num_rows() - 3000)];
            let (all, kept) = crate::batch::entries_of(&long, own);
            for copies in [[true, true], [false, false], [true, false], [false, true]] {
                let said = format!("{shape:?}, copies {copies:?}");
                let sources = [source_of_shape(&halves[0], shape, crate::engine::DEFAULT_INDEX, 1000, copies[0]), source_of_shape(&halves[1], shape, crate::engine::DEFAULT_INDEX, 1000, copies[1])];
                // Copied: a row of a file without a copy has no entry in
                // the copy's column, where the merged file has one.
                let copied = build_as(&sources, shape, Together::NONE).unwrap();
                let merged = read_all(&copied.data);
                assert_eq!(crate::batch::entries_of(&merged, own).0, all, "{said}");
                assert_eq!(merged.column_by_name(&short).is_some(), copies.contains(&true), "{said}");
                if let Some(told) = crate::parquet_out::short_footer(&copied.metadata) {
                    let first = footer_of(&sources[0].data, "").unwrap().num_row_groups();
                    let has: Vec<bool> = told.maps[own].row_groups.iter().map(Option::is_some).collect();
                    assert!(has.iter().enumerate().all(|(g, has)| *has == copies[usize::from(g >= first)]), "{said}: {has:?}");
                }
                // Written again: every row has its copy.
                let built = build_as(&sources, shape, again).unwrap();
                let merged = read_all(&built.data);
                assert_eq!(crate::batch::entries_of(&merged, own).0, all, "{said}");
                assert_eq!(crate::batch::entries_of(&merged, &short).0, kept, "{said}");
                let told = crate::parquet_out::short_footer(&built.metadata).unwrap().maps.remove(own).unwrap();
                assert_eq!(told.row_groups.len(), built.metadata.num_row_groups(), "{said}");
                assert!((0..told.row_groups.len()).all(|g| told.holds(g, ["model", "tool"]) && !told.holds(g, ["messages"])), "{said}");
                assert_eq!(built.again_rows, long.num_rows() as u64, "{said}");
                assert!(ColumnStats::from_footer(&built.metadata).sizes.iter().all(|(id, _)| *id < crate::batch::SHORT_FIELD_IDS), "{said}");
            }
        }
    }

    /// Files a writer gave no copy, of rows that are due one, are given
    /// the copy's column by the merge that writes their rows again: at
    /// once where their footers tell it, by the bytes they count, and
    /// else when the rows have been read, the merge being made again. A
    /// process told to make no copies gives them none.
    #[test]
    fn rows_of_files_without_a_copy_are_given_one_when_they_are_written_again() {
        let set = "time-buckets,group-counts,seg3,positions,fields,minutes";
        let again = Together::by_rows(2000, 3000);
        // One value of 300 bytes beside six of a letter or two, which no
        // footer tells of, and values of 9,000 beside two short ones,
        // which their footers tell of. So does the footer of spans of one
        // prompt of 20 kB among 24 short attributes each.
        let longer = |first: usize| with_own(&batch(first, 3000), |row| vec![("model", format!("m{}", row % 3)), ("prompt", noise(first + row, 9000)), ("tool", format!("t{}", row % 5))]);
        let prompted = with_own(&batch(0, 300), |row| {
            let mut entries = vec![("gen_ai.prompt", noise(row, 20_000))];
            entries.extend(["a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l", "m", "n", "o", "p", "q", "r", "s", "t", "u", "v", "w", "x"].map(|key| (key, format!("value-{}", row % 9))));
            entries
        });
        let prompted = footer_of(&source_as(&prompted, set, 100, false).data, "").unwrap();
        assert!(copy_told(&[&prompted], Shape::Otel, &[true; 3]) && !copy_told(&[&prompted], Shape::Otel, &[false; 3]));
        for (told, batches) in [(false, [brief_batch(0, 3000), brief_batch(3000, 3000)]), (true, [longer(0), longer(3000)])] {
            let sources = [source_as(&batches[0], set, 1000, false), source_as(&batches[1], set, 1000, false)];
            let footers: Vec<ParquetMetaData> = sources.iter().map(|source| footer_of(&source.data, "").unwrap()).collect();
            let footers: Vec<&ParquetMetaData> = footers.iter().collect();
            assert!(footers.iter().all(|footer| crate::parquet_out::short_footer(footer).is_none()));
            assert_eq!(copy_told(&footers, Shape::Otel, &[true; 6]), told);
            assert!(!copy_told(&footers, Shape::Otel, &[false; 6]));
            // Found as the rows are read, the merge stops and says so.
            let paths = ["a", "b"];
            let whole: Vec<Arc<Window>> = sources.iter().map(|source| Arc::new(Window::whole(source.data.clone()))).collect();
            let first = splice_into(Vec::new(), &footers, &paths, Shape::Otel, again, Copying::Found, &mut |source, _| Ok(whole[source].clone()));
            assert_eq!(first.as_ref().err().map(|err| err.downcast_ref::<WantsCopy>().is_some()), if told { None } else { Some(true) });
            // Copied, the row groups are as they were.
            let copied = build_as(&sources, Shape::Otel, Together::NONE).unwrap();
            assert!(read_all(&copied.data).column_by_name(SHORT).is_none() && crate::parquet_out::short_footer(&copied.metadata).is_none());
            // Written again, each has a copy, as the file of a writer that
            // makes them has.
            let built = build_as(&sources, Shape::Otel, again).unwrap();
            let merged = read_all(&built.data);
            let wanted = entries_of(&arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap(), col::LOG_ATTRIBUTES);
            assert_eq!(entries_of(&merged, col::LOG_ATTRIBUTES), wanted);
            let short: Vec<Vec<(String, String)>> = wanted.iter().map(|row| row.iter().filter(|(_, value)| value.len() <= crate::batch::LONG_VALUE).cloned().collect()).collect();
            assert_eq!(entries_of(&merged, SHORT), short);
            let copy = crate::parquet_out::short_footer(&built.metadata).unwrap().maps.remove(col::LOG_ATTRIBUTES).unwrap();
            assert_eq!((built.metadata.num_row_groups(), copy.row_groups.len()), (2, 2));
            assert!((0..2).all(|g| copy.holds(g, ["model", "tool"]) && !copy.holds(g, ["prompt"])));
            // A process told to make no copies makes the file a merge
            // made before there were any: no column, and nothing said.
            let (none, none_footer) = spliced_as(&sources, again, Copying::None).unwrap();
            let merged = read_all(&none);
            assert_eq!(entries_of(&merged, col::LOG_ATTRIBUTES), wanted);
            assert!(merged.column_by_name(SHORT).is_none() && crate::parquet_out::short_footer(&none_footer).is_none());
            assert_eq!(none_footer.file_metadata().schema_descr().root_schema(), footers[0].file_metadata().schema_descr().root_schema());
            let with = source_as(&arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap(), set, 3000, true);
            let (made, by_writer) = (footer_of(&built.data, "").unwrap(), footer_of(&with.data, "").unwrap());
            assert_eq!(made.file_metadata().schema_descr().root_schema(), by_writer.file_metadata().schema_descr().root_schema());
            // And is merged from then on as any file with a copy.
            let once = Source { file: LiveFile { rows: 6000, size: built.data.len() as u64, ..sources[0].file.clone() }, data: built.data.clone(), index: built.index.clone().map(|(index, _)| Bytes::from(index)) };
            let twice = build_as(&[once, source_as(&batches[0], set, 1000, false)], Shape::Otel, again).unwrap();
            let told_twice = crate::parquet_out::short_footer(&twice.metadata).unwrap().maps.remove(col::LOG_ATTRIBUTES).unwrap();
            assert_eq!(told_twice.row_groups.iter().filter(|said| said.is_some()).count(), twice.metadata.num_row_groups());
        }
    }

    /// A merge by a process told to make no copies
    /// (`SIGLAKE_SHORT_ATTRIBUTES=off`) gives the rows it writes again
    /// none, in a file that has the copy's column of its sources too: the
    /// row group has no entry there and is said to have no copy. A row
    /// group it copies is as it was, with the copy it had. And no rows
    /// stop it for a copy they are due.
    #[test]
    fn a_merge_told_to_make_no_copies_gives_the_rows_it_writes_again_none() {
        let set = "time-buckets,group-counts,seg3,positions,fields,minutes";
        let again = Together::by_rows(2000, 3000);
        // Small row groups with a copy, one that is not small with its
        // copy, and small ones without.
        let batches = [long_batch(0, 3000, "prompt"), long_batch(3000, 3000, "prompt"), long_batch(6000, 3000, "prompt")];
        let sources = [source_as(&batches[0], set, 1000, true), source_as(&batches[1], set, 3000, true), source_as(&batches[2], set, 1000, false)];
        let wanted = entries_of(&arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap(), col::LOG_ATTRIBUTES);
        let short: Vec<Vec<(String, String)>> = wanted.iter().map(|row| row.iter().filter(|(_, value)| value.len() <= crate::batch::LONG_VALUE).cloned().collect()).collect();
        let copy_of = |footer: &ParquetMetaData| crate::parquet_out::short_footer(footer).and_then(|mut said| said.maps.remove(col::LOG_ATTRIBUTES));

        // A process that makes copies gives each row group written again
        // its own, and keeps the one copied.
        let (made, made_footer) = spliced_as(&sources, again, Copying::Found).unwrap();
        assert_eq!(made_footer.row_groups().iter().map(|group| group.num_rows()).collect::<Vec<_>>(), [3000, 3000, 3000]);
        assert_eq!(entries_of(&read_all(&made), SHORT), short);
        assert!(copy_of(&made_footer).unwrap().row_groups.iter().all(Option::is_some));

        // Told to make none: the map is whole, the row groups written
        // again have no entry in the copy's column, and the one copied
        // has every one it had.
        let (none, none_footer) = spliced_as(&sources, again, Copying::None).unwrap();
        assert_eq!(none_footer.row_groups().iter().map(|group| group.num_rows()).collect::<Vec<_>>(), [3000, 3000, 3000]);
        let merged = read_all(&none);
        assert_eq!(entries_of(&merged, col::LOG_ATTRIBUTES), wanted);
        let kept = entries_of(&merged, SHORT);
        assert!(kept[..3000].iter().chain(&kept[6000..]).all(|row| row.is_empty()));
        assert_eq!(kept[3000..6000], short[3000..6000]);
        let said = copy_of(&none_footer).unwrap();
        assert_eq!(said.row_groups.iter().map(Option::is_some).collect::<Vec<_>>(), [false, true, false]);
        assert!(said.holds(1, ["model", "tool"]) && !said.holds(1, ["prompt"]) && !said.holds(0, ["model"]) && !said.holds(2, ["model"]));
        // The copy that was copied is the bytes it was.
        let copied = |footer: &ParquetMetaData, group: usize| -> Vec<(i64, i64)> {
            footer.row_group(group).columns().iter().filter(|column| column.column_path().parts()[0] == SHORT).map(|column| (column.compressed_size(), column.num_values())).collect()
        };
        assert_eq!(copied(&none_footer, 1), copied(&footer_of(&sources[1].data, "").unwrap(), 0));
        assert!(copied(&none_footer, 1).iter().all(|(_, values)| *values > 3000) && copied(&none_footer, 0).iter().all(|(_, values)| *values == 3000));
        // It has the columns the file of a process that makes copies has.
        assert_eq!(none_footer.file_metadata().schema_descr().root_schema(), made_footer.file_metadata().schema_descr().root_schema());

        // Where it writes every row group again, the file has the column
        // its sources have and says nothing of it: it is read as a file
        // without one.
        let (none, none_footer) = spliced_as(&[source_as(&batches[0], set, 1000, true), source_as(&batches[2], set, 1000, true)], again, Copying::None).unwrap();
        let merged = read_all(&none);
        assert!(entries_of(&merged, SHORT).iter().all(|row| row.is_empty()) && merged.num_rows() == 6000);
        assert!(crate::parquet_out::short_footer(&none_footer).is_none());

        // Rows due a copy that no source has a column for do not stop it,
        // whether their footers tell of them or not, and what it writes
        // has no such column.
        let longer = |first: usize| with_own(&batch(first, 600), |row| vec![("model", format!("m{}", row % 3)), ("prompt", noise(first + row, 9000)), ("tool", format!("t{}", row % 5))]);
        for (told, due) in [(false, [brief_batch(0, 600), brief_batch(600, 600)]), (true, [longer(0), longer(600)])] {
            let sources = [source_as(&due[0], set, 200, false), source_as(&due[1], set, 200, false)];
            let footers: Vec<ParquetMetaData> = sources.iter().map(|source| footer_of(&source.data, "").unwrap()).collect();
            assert_eq!(copy_told(&footers.iter().collect::<Vec<_>>(), Shape::Otel, &[true; 6]), told);
            // A process that makes copies is stopped by them, or told.
            assert_eq!(spliced_as(&sources, again, Copying::Found).err().map(|err| err.downcast_ref::<WantsCopy>().is_some()), if told { None } else { Some(true) });
            let (none, none_footer) = spliced_as(&sources, again, Copying::None).unwrap();
            assert!(read_all(&none).column_by_name(SHORT).is_none() && crate::parquet_out::short_footer(&none_footer).is_none());
            assert_eq!((none_footer.num_row_groups(), none_footer.file_metadata().num_rows()), (1, 1200));
        }
    }

    /// Only the word `off` turns the copies off.
    #[test]
    fn copies_are_off_by_one_word() {
        assert!(crate::batch::short_copies_off(Some("off")) && crate::batch::short_copies_off(Some(" off\n")));
        for said in [None, Some(""), Some("OFF"), Some("Off"), Some("0"), Some("false"), Some("no"), Some("on"), Some("of f")] {
            assert!(!crate::batch::short_copies_off(said), "{said:?}");
        }
        // And this process, which was told nothing, makes them.
        assert_eq!(Copying::told(), Copying::Found);
    }

    /// A row group written again of which nothing has been long so far
    /// is held for a copy up to a bound far under the one of a row group
    /// of long values, and past either nothing more is worked out for it:
    /// its rows are given no copy.
    #[test]
    fn a_row_group_without_a_long_value_is_not_held_for_a_copy_past_a_bound() {
        use crate::batch::Held;
        let rows = |long: usize, short_bytes: u64| Held { long, short_bytes, all_bytes: short_bytes + long as u64 * 1000 };
        let open = |long: usize, short_bytes: u64| Again { rows: Vec::new(), copies: Some(Vec::new()), long_keys: Default::default(), held: rows(long, short_bytes) };
        // Nothing long yet: held to the bound and no further.
        assert!(open(0, 0).keeps(&rows(0, NO_LONG_HELD_MOST)) && !open(0, 1).keeps(&rows(0, NO_LONG_HELD_MOST)));
        assert!(open(0, NO_LONG_HELD_MOST - 10).keeps(&rows(0, 10)) && !open(0, NO_LONG_HELD_MOST - 10).keeps(&rows(0, 11)));
        // A long value, before or now: held to the bound of any copy.
        assert!(open(1, NO_LONG_HELD_MOST).keeps(&rows(0, 1 << 20)) && open(0, NO_LONG_HELD_MOST - 10).keeps(&rows(1, 1 << 20)));
        assert!(open(1, COPY_HELD_MOST - 10).keeps(&rows(0, 10)) && !open(1, COPY_HELD_MOST - 10).keeps(&rows(3, 11)));
        const { assert!(NO_LONG_HELD_MOST * 4 <= COPY_HELD_MOST) };

        // Of rows with nothing long, in a file that has the copy's column
        // of one source: a row group under the bound has no copy, since
        // nothing in it is long, and its rows have their map whole.
        let set = "time-buckets,group-counts,seg3,positions,fields,minutes";
        let plain = |first: usize| with_own(&batch(first, 3000), |row| vec![("model", format!("m{}", row % 3)), ("tool", format!("t{}", row % 5)), ("path", format!("/orders/{}", (first + row) % 97))]);
        let batches = [plain(0), long_batch(3000, 3000, "prompt"), plain(6000)];
        let sources = [source_as(&batches[0], set, 1000, true), source_as(&batches[1], set, 3000, true), source_as(&batches[2], set, 1000, true)];
        let (data, footer) = spliced_as(&sources, Together::by_rows(2000, 3000), Copying::Found).unwrap();
        let merged = read_all(&data);
        assert_eq!(entries_of(&merged, col::LOG_ATTRIBUTES), entries_of(&arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap(), col::LOG_ATTRIBUTES));
        let said = crate::parquet_out::short_footer(&footer).unwrap().maps.remove(col::LOG_ATTRIBUTES).unwrap();
        assert_eq!(said.row_groups.iter().map(Option::is_some).collect::<Vec<_>>(), [false, true, false]);
        let kept = entries_of(&merged, SHORT);
        assert!(kept[..3000].iter().chain(&kept[6000..]).all(|row| row.is_empty()) && kept[3000..6000].iter().all(|row| row.len() >= 2));

        // Past the bound nothing more is held or counted of a row group
        // with nothing long: its rows alone, for the entries without a
        // value that stand where a copy would.
        let long_rows = read_all(&sources[1].data);
        assert!(long_rows.column_by_name(SHORT).is_some());
        let wide = with_own(&long_rows, |row| ["a", "b", "c", "d", "e", "f", "g", "h"].iter().enumerate().map(|(k, key)| (*key, format!("{:0250}", row + k))).collect());
        let each = Held::of(wide.column_by_name(col::LOG_ATTRIBUTES).unwrap().as_map()).unwrap();
        assert_eq!((each.long, each.short_bytes), (0, 3000 * 8 * 251));
        let fit = (NO_LONG_HELD_MOST / each.short_bytes) as usize;
        let copies = |leaves: Vec<usize>, made: bool| Copies { own: Some(col::LOG_ATTRIBUTES), wants: leaves.is_empty() && made, leaves, sources: Vec::new(), long_keys: Vec::new(), row_groups: Vec::new(), open: None, made };
        let mut short = copies(vec![0, 1], true);
        for read in 1..=fit + 3 {
            short.read(&wide);
            let open = short.open.as_ref().unwrap();
            assert_eq!((open.rows.len(), open.copies.as_ref().map(Vec::len), open.held.short_bytes), (read, (read <= fit).then_some(read), read.min(fit) as u64 * each.short_bytes));
        }
        // With a long value among the first rows it is held on.
        let mut long = copies(vec![0, 1], true);
        long.read(&long_rows);
        for _ in 0..fit + 3 {
            long.read(&wide);
        }
        assert_eq!(long.open.as_ref().unwrap().copies.as_ref().map(Vec::len), Some(fit + 4));
        // A process told to make none holds none from the first.
        let mut none = copies(vec![0, 1], false);
        none.read(&long_rows);
        none.read(&long_rows);
        let open = none.open.as_ref().unwrap();
        assert_eq!((open.rows.len(), open.copies.is_none(), open.held), (2, true, Held::default()));
        // In a file without the copy's column the rows are counted the
        // same way, so that no merge is made again for a row group that
        // would be given no copy: one left at the bound does not stop
        // it, whatever comes after, and one of long values does.
        let (mut left, mut due) = (copies(Vec::new(), true), copies(Vec::new(), true));
        for _ in 0..fit + 1 {
            left.read(&wide);
        }
        left.read(&long_rows);
        assert!(left.end(&wide.schema(), &mut Vec::new()).is_ok() && left.row_groups == [None]);
        due.read(&long_rows);
        assert!(due.end(&wide.schema(), &mut Vec::new()).is_err_and(|err| err.downcast_ref::<WantsCopy>().is_some()));

        // The copy of rows with nothing long is their map as it was read,
        // under the copy's names: what is made of it entry by entry.
        let map = batches[0].column_by_name(col::LOG_ATTRIBUTES).unwrap().as_map();
        let field = crate::batch::short_field(batches[0].schema().field_with_name(col::LOG_ATTRIBUTES).unwrap()).unwrap();
        let held = Held::of(map).unwrap();
        assert_eq!(held.long, 0);
        let (whole, (made, long_keys)) = (crate::batch::short_whole(&field, map).unwrap(), crate::batch::short_made(&field, map, &held).unwrap());
        assert!(long_keys.is_empty());
        assert_eq!(arrow::array::Array::data_type(&whole), arrow::array::Array::data_type(&made));
        assert_eq!(arrow::array::Array::to_data(&whole), arrow::array::Array::to_data(&made));
        // And of a part of the rows, which begins past the first entry.
        let part = map.slice(1000, 500);
        let (whole, (made, _)) = (crate::batch::short_whole(&field, &part).unwrap(), crate::batch::short_made(&field, &part, &Held::of(&part).unwrap()).unwrap());
        let entries = |copy: &arrow::array::MapArray| -> Vec<Vec<(String, String)>> {
            let (keys, values) = (copy.keys().as_string::<i32>(), copy.values().as_string::<i32>());
            copy.value_offsets().windows(2).map(|row| (row[0] as usize..row[1] as usize).map(|entry| (keys.value(entry).to_string(), values.value(entry).to_string())).collect()).collect()
        };
        assert_eq!(entries(&whole), entries(&made));
        assert_eq!(entries(&whole).len(), 500);
    }

    /// The index of a merge is written through what stops it: nothing
    /// more is taken once the merge is to be made again, and what was
    /// taken before went where it was to go.
    #[test]
    fn the_index_of_a_merge_that_is_made_again_takes_nothing_more() {
        let stopped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut to = Stopping { to: Vec::new(), stopped: stopped.clone() };
        to.write_all(b"PFA1").unwrap();
        to.flush().unwrap();
        stopped.store(true, std::sync::atomic::Ordering::Relaxed);
        // Not as a write that was interrupted, which is tried again.
        let refused = to.write_all(b"more").unwrap_err();
        assert!(refused.kind() != std::io::ErrorKind::Interrupted && refused.to_string().contains("made again"));
        assert!(to.flush().is_err());
        assert_eq!(to.to, b"PFA1");
    }

    /// Merges of old files under way at once: one, and one more for every
    /// two processors the server leaves idle, up to the most allowed.
    #[test]
    fn small_row_groups_are_written_again_as_one_in_their_order() {
        // Sources of small row groups, of one that is not small, and of
        // small ones again.
        let batches = [batch(0, 5000), batch(5000, 4000), batch(9000, 2500)];
        let set = "time-buckets,group-counts,seg3,positions,fields,minutes";
        let sources = [source_of_groups(&batches[0], set, 1000), source_of_groups(&batches[1], set, 4000), source_of_groups(&batches[2], set, 500)];
        let copied = build(&sources, Shape::Otel).unwrap();
        assert_eq!((copied.metadata.num_row_groups(), copied.again_rows), (11, 0));

        // With a row group under 2,000 rows small and 3,000 rows a full
        // one: the first source's five become two, the second source's is
        // copied, and the third's five become one.
        let built = build_as(&sources, Shape::Otel, Together::by_rows(2000, 3000)).unwrap();
        let groups = |built: &Built| -> Vec<i64> { built.metadata.row_groups().iter().map(|g| g.num_rows()).collect() };
        assert_eq!((groups(&built), built.again_rows), (vec![3000, 2000, 4000, 2500], 7500));
        // With 4,000 a full one, what would be left of the first source
        // is a small group by itself, and goes with the rest.
        let fuller = build_as(&sources, Shape::Otel, Together::by_rows(2000, 4000)).unwrap();
        assert_eq!((groups(&fuller), fuller.again_rows), (vec![5000, 4000, 2500], 7500));

        // The rows are the same rows in the same order, whichever way.
        let rows_of = |data: &Bytes| -> RecordBatch {
            let batches: Vec<RecordBatch> = ParquetRecordBatchReaderBuilder::try_new(data.clone()).unwrap().with_batch_size(100_000).build().unwrap().map(|batch| batch.unwrap()).collect();
            arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap()
        };
        let wanted = rows_of(&copied.data);
        assert_eq!(wanted.num_rows(), 11_500);
        assert!(rows_of(&built.data) == wanted && rows_of(&fuller.data) == wanted);
        // So the index, which numbers them, is the one made when all are
        // copied, and so is what the footer says of the file as a whole.
        assert!(built.index == copied.index && fuller.index == copied.index);
        assert_eq!(built.metadata.file_metadata().key_value_metadata(), copied.metadata.file_metadata().key_value_metadata());
        // The row group that was copied is its source's, byte for byte.
        let sizes = |group: &parquet::file::metadata::RowGroupMetaData| -> Vec<i64> { group.columns().iter().map(|c| c.compressed_size()).collect() };
        assert_eq!(sizes(built.metadata.row_group(2)), sizes(footer_of(&sources[1].data, "").unwrap().row_group(0)));
        // A row group written again has what a reader looks for in one:
        // the least and greatest of its times, and where its pages are.
        let ts = built.metadata.row_group(0).columns().iter().position(|c| c.column_path().string() == col::TIMESTAMP_NS).unwrap();
        assert!(built.metadata.row_group(0).column(ts).statistics().is_some_and(|s| s.min_bytes_opt().is_some() && s.max_bytes_opt().is_some()));
        let pages = built.metadata.page_index().expect("where the pages are");
        assert!((0..4).all(|g| pages.offset_index(g, ts).is_some() && pages.column_index(g, ts).is_some()));
        // Its rows are in no order of their columns, and the file says of
        // none that they are.
        assert!(copied.metadata.row_groups().iter().all(|g| g.sorting_columns().is_some()));
        assert!(built.metadata.row_groups().iter().all(|g| g.sorting_columns().is_none()));
        // Fewer and larger groups take fewer bytes.
        assert!(built.data.len() < copied.data.len() && fuller.data.len() < built.data.len(), "{}, {} and {} bytes", copied.data.len(), built.data.len(), fuller.data.len());

        // A small row group with none beside it is copied: writing it
        // again would gain nothing.
        let lone = [source_of_groups(&batches[1], set, 4000), source_of_groups(&batches[2], set, 2500), source_of_groups(&batches[1], set, 4000)];
        let built = build_as(&lone, Shape::Otel, Together::by_rows(3000, 3000)).unwrap();
        assert_eq!((built.metadata.num_row_groups(), built.again_rows), (3, 0));
        assert!(built.data == build(&lone, Shape::Otel).unwrap().data);
    }

    /// Few rows that are many bytes are no small row group, and small
    /// ones are put together up to the bytes of a full one as well as up
    /// to its rows.
    #[test]
    fn a_row_group_is_small_by_its_bytes_as_well_and_full_by_them() {
        let batches = [batch(0, 5000), batch(5000, 4000), batch(9000, 1500)];
        let set = "time-buckets,group-counts,seg3,positions,fields,minutes";
        // Five row groups of 1,000 rows, one of 4,000, three of 500.
        let sources = [source_of_groups(&batches[0], set, 1000), source_of_groups(&batches[1], set, 4000), source_of_groups(&batches[2], set, 500)];
        let stored = |source: &Source| -> Vec<u64> { footer_of(&source.data, "").unwrap().row_groups().iter().map(|g| g.compressed_size() as u64).collect() };
        let (thousands, five_hundreds) = (stored(&sources[0]), stored(&sources[2]));
        let (least, most) = (*thousands.iter().min().unwrap(), *thousands.iter().max().unwrap());
        // What the bounds below are chosen by: a row group of 500 rows is
        // fewer bytes than any of 1,000, and those of 1,000 are near
        // enough alike.
        assert!(five_hundreds.iter().all(|bytes| *bytes < least) && most < 2 * least - 1, "{thousands:?} {five_hundreds:?}");
        assert!(five_hundreds.iter().sum::<u64>() < 2 * least - 1 && five_hundreds.iter().sum::<u64>() > least, "{thousands:?} {five_hundreds:?}");
        let groups = |built: &Built| -> Vec<i64> { built.metadata.row_groups().iter().map(|g| g.num_rows()).collect() };
        let copied = build(&sources, Shape::Otel).unwrap();
        assert_eq!(groups(&copied), [1000, 1000, 1000, 1000, 1000, 4000, 500, 500, 500]);

        // By rows alone every group under 2,000 rows is small, and they
        // become as few as their rows allow, whatever their bytes: what a
        // merge did when rows were all it looked at.
        let by_rows = build_as(&sources, Shape::Otel, Together::by_rows(2000, 100_000)).unwrap();
        assert_eq!((groups(&by_rows), by_rows.again_rows), (vec![5000, 4000, 1500], 6500));

        // A row group of 1,000 rows is few rows; where it is as many bytes
        // as a small one may not be, it is copied as it is, and only those
        // of 500 rows are written again.
        let few_rows_many_bytes = Together { small_rows: 2000, small_bytes: least, rows: 100_000, bytes: u64::MAX, held: u64::MAX, most: usize::MAX };
        let built = build_as(&sources, Shape::Otel, few_rows_many_bytes).unwrap();
        assert_eq!((groups(&built), built.again_rows), (vec![1000, 1000, 1000, 1000, 1000, 4000, 1500], 1500));
        let sizes = |group: &parquet::file::metadata::RowGroupMetaData| -> Vec<i64> { group.columns().iter().map(|c| c.compressed_size()).collect() };
        let first = footer_of(&sources[0].data, "").unwrap();
        for g in 0..5 {
            assert_eq!(sizes(built.metadata.row_group(g)), sizes(first.row_group(g)), "row group {g} is its source's");
        }
        // With every one of them so many bytes, nothing is written again
        // and the file is the one that copies all.
        let none_small = build_as(&sources, Shape::Otel, Together { small_rows: 2000, small_bytes: 1, rows: 100_000, bytes: u64::MAX, held: u64::MAX, most: usize::MAX }).unwrap();
        assert_eq!(none_small.again_rows, 0);
        assert!(none_small.data == copied.data);

        // Small ones are put together until they are the bytes of a full
        // one: here the bytes of two row groups of 1,000 rows, where the
        // rows of a full one are never reached. The first source's five
        // become one of two and, because one left by itself would be a
        // small one, one of three; the third source's three are fewer
        // bytes than a full one and become one.
        let full_by_bytes = Together { small_rows: 2000, small_bytes: u64::MAX, rows: 100_000, bytes: 2 * least - 1, held: u64::MAX, most: usize::MAX };
        let built = build_as(&sources, Shape::Otel, full_by_bytes).unwrap();
        assert_eq!((groups(&built), built.again_rows), (vec![2000, 3000, 4000, 1500], 6500));

        // Both at once, as a merge has them: full at 1,000 rows or at the
        // bytes of two row groups of 1,000, small under 2,000 rows and
        // under the bytes of one of 1,000. Those of 1,000 rows are copied;
        // those of 500 become one of 1,000 rows, full by its rows, and
        // the one left is small and alone: it goes with them.
        let both = Together { small_rows: 2000, small_bytes: least, rows: 1000, bytes: 2 * least - 1, held: u64::MAX, most: usize::MAX };
        let built = build_as(&sources, Shape::Otel, both).unwrap();
        assert_eq!((groups(&built), built.again_rows), (vec![1000, 1000, 1000, 1000, 1000, 4000, 1500], 1500));
        // And what is left is no small one when it is many bytes, though
        // it is few rows: with a small one under the bytes of 500 rows'
        // worth, nothing of the third source is small either.
        let fewer = Together { small_rows: 2000, small_bytes: *five_hundreds.iter().min().unwrap(), rows: 1000, bytes: 2 * least - 1, held: u64::MAX, most: usize::MAX };
        assert_eq!(build_as(&sources, Shape::Otel, fewer).unwrap().again_rows, 0);

        // Whichever way, the rows are the same rows in the same order, and
        // the index, which numbers them, is the same index.
        let rows_of = |data: &Bytes| -> RecordBatch {
            let batches: Vec<RecordBatch> = ParquetRecordBatchReaderBuilder::try_new(data.clone()).unwrap().with_batch_size(100_000).build().unwrap().map(|batch| batch.unwrap()).collect();
            arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap()
        };
        let wanted = rows_of(&copied.data);
        for together in [few_rows_many_bytes, full_by_bytes, both] {
            let built = build_as(&sources, Shape::Otel, together).unwrap();
            assert!(rows_of(&built.data) == wanted && built.index == copied.index, "{together:?}");
        }
    }

    /// A merged file says how many rows of a long column are read at one time
    /// as its sources do, of the row group that it has them in; and of those
    /// of an earlier release, which do not say it, by their pages.
    #[test]
    fn a_merged_file_says_how_many_rows_are_read_at_one_time() {
        let long = source(&room::tests::long_among_short(), "");
        let mut unsaid = long.data.to_vec();
        let at = unsaid.windows(room::WIDE_KEY.len()).rposition(|bytes| bytes == room::WIDE_KEY.as_bytes()).unwrap();
        unsaid[at] = b'-';
        let short = || source(&room::tests::said_by_resources(Shape::Otel, b"a", 10, 100), "");
        for data in [long.data, unsaid.into()] {
            let sources = [short(), short(), Source { data, file: long.file.clone(), index: None }];
            let built = build_as(&sources, Shape::Otel, Together::default()).unwrap();
            let footer = &built.metadata;
            let at_once: Vec<_> = (0..footer.num_row_groups()).map(|g| (footer.row_group(g).num_rows(), room::rows_at_once(footer, g, |_| true, room::READ_ROWS))).collect();
            assert_eq!(at_once, [(200, room::READ_ROWS), (40_400, 8)]);
        }
    }

    /// What a resource says is stored once and read in every row, so row
    /// groups of a few kilobytes are put together only as far as the rows
    /// that are read at one time can be held.
    #[test]
    fn small_row_groups_are_put_together_as_far_as_their_rows_can_be_read() {
        use crate::room::tests::{attribute, message, saying};
        let source = |whose: &[u8], long, rows| source(&crate::room::tests::said_by_resources(Shape::Otel, whose, long, rows), "");
        let read = |data: &Bytes, footer: &ParquetMetaData| -> usize {
            let at_once = (0..footer.num_row_groups()).map(|g| room::rows_at_once(footer, g, |_| true, room::READ_ROWS)).min().unwrap();
            let batches = ParquetRecordBatchReaderBuilder::try_new(data.clone()).unwrap().with_batch_size(at_once).build().unwrap();
            batches.map(|batch| batch.unwrap().column_by_name(col::RESOURCE_ATTRIBUTES).unwrap().as_map().values().as_string::<i32>().iter().filter(|value| value.is_some_and(|value| value.len() == 1 << 20)).count()).sum()
        };
        let groups = |built: &Built| -> Vec<i64> { built.metadata.row_groups().iter().map(|g| g.num_rows()).collect() };
        // A megabyte in each row: of 1,000 rows it is none that is put with
        // others, and of 400 two are as many as a batch holds.
        let long: Vec<Source> = (0..3).map(|_| source(b"a", 1 << 20, 1_000)).collect();
        let built = build_as(&long, Shape::Otel, Together::default()).unwrap();
        assert_eq!((groups(&built), built.again_rows, read(&built.data, &built.metadata)), (vec![1_000; 3], 0, 3_000));
        let fewer: Vec<Source> = [b"a", b"b", b"c", b"d", b"e"].map(|letter| source(letter, 1 << 20, 400)).into();
        let built = build_as(&fewer, Shape::Otel, Together::default()).unwrap();
        assert_eq!((groups(&built), built.again_rows, read(&built.data, &built.metadata)), (vec![800, 800, 400], 2_000, 2_000));
        // The merge has held some 64 megabytes of them at one time, and not
        // the 400 of a row group.
        let at_once = READ_AT_ONCE.take();
        assert!((32..=64).contains(&at_once), "{at_once}");
        // And merged again none of it is written again.
        let sources = [Source { data: built.data.clone(), ..source(b"a", 1 << 20, 400) }, source(b"f", 1 << 20, 400)];
        assert_eq!(build_as(&sources, Shape::Otel, Together::default()).unwrap().again_rows, 800);

        // Each value is once in the row group, as its source has it, as far as
        // a dictionary is let be (8 MiB), and it ends there: at the eighth of
        // a megabyte and what counts them, though not where the next has one
        // that is there already.
        for (letters, ends) in [(b"abcdefg".as_slice(), vec![700]), (b"abcdefghij", vec![700, 300]), (b"abcdefgabc", vec![1_000]), (b"abcdefgabh", vec![900, 100])] {
            let sources: Vec<Source> = letters.iter().map(|letter| source(&[*letter], 1 << 20, 100)).collect();
            let built = build_as(&sources, Shape::Otel, Together::default()).unwrap();
            assert_eq!((groups(&built), read(&built.data, &built.metadata), built.again_rows), (ends, 100 * letters.len(), 100 * letters.len() as u64));
            for group in built.metadata.row_groups() {
                assert!(group.total_byte_size() < 8 << 20, "{} bytes", group.total_byte_size());
            }
        }
        // So is what else is said once for many rows, each in its column.
        let word = |letter: u8| crate::room::tests::text(&[letter].repeat(1 << 20));
        let says: [(&str, usize, &dyn Fn(u8) -> Vec<u8>); 4] = [
            (col::SERVICE_NAME, 1, &|letter| message(&[(1, &message(&[(1, &attribute(b"service.name", &word(letter)))]))])),
            (col::RESOURCE_SCHEMA_URL, 1, &|letter| message(&[(3, &[letter].repeat(1 << 20))])),
            (col::SCOPE_NAME, 2, &|letter| message(&[(1, &word(letter))])),
            (col::SCOPE_VERSION, 2, &|letter| message(&[(1, &message(&[(2, &[letter].repeat(1 << 20))]))])),
        ];
        for (column, whose, says) in says {
            let sources: Vec<Source> = b"abcdefghij".map(|letter| {
                let (said, mut around) = (says(letter), [&[][..]; 4]);
                around[whose] = &said;
                let mut rows = crate::otlp::Rows::new(Shape::Otel);
                rows.note_sources();
                rows.decode(&saying(Shape::Otel, &around, 100, &[]));
                self::source(&rows.finish().0, "")
            }).into();
            let built = build_as(&sources, Shape::Otel, Together::default()).unwrap();
            assert_eq!(groups(&built), [700, 300], "{column}");
            assert!(built.data.len() < 1 << 20, "{column}: {} bytes", built.data.len());
        }
        // One that keeps more than any row group is let is copied, and a
        // longer one than is mostly let has as long a one made beside it.
        let props = |mib: usize| writer_properties(&ParquetOptions { dictionary_page_bytes: mib << 20, ..ParquetOptions::default() }, Shape::Otel).unwrap();
        let keeping = |letters: std::ops::Range<u8>, mib| {
            let batch = crate::room::tests::said_by_resources(Shape::Otel, &letters.collect::<Vec<u8>>(), 1 << 20, 10);
            Source { data: encode(&batch, &props(mib), 0, Vec::new()).unwrap().bytes, ..self::source(&batch, "") }
        };
        for (first, made, again) in [(b'A'..b'A' + 33, vec![330, 40], 40), (b'A'..b'A' + 12, vec![120, 40], 160)] {
            let sources = [keeping(first, 64), keeping(b'a'..b'a' + 2, 64), keeping(b'c'..b'c' + 2, 64)];
            let built = build_as(&sources, Shape::Otel, Together::default()).unwrap();
            assert_eq!((groups(&built), built.again_rows), (made, again));
        }

        // It is the rows read at one time that are looked at, and not the
        // row group: of 9,000 rows each these are one, though they hold
        // four times what a batch is let hold here, since none lies in more
        // than two of them.
        let many: Vec<Source> = (0..8).map(|_| source(b"a", 1_000, 9_000)).collect();
        let held = Together { held: 18_000_000, ..Together::default() };
        READ_AT_ONCE.take();
        assert_eq!(groups(&build_as(&many, Shape::Otel, held).unwrap()), [72_000]);
        assert_eq!(READ_AT_ONCE.take(), room::READ_ROWS);
        assert_eq!(groups(&build_as(&many, Shape::Otel, Together { held: 17_999_999, ..held }).unwrap()), [9_000; 8]);

        // A row group whose footer does not say what it holds is copied.
        let few = [source(b"a", 1_000, 100), source(b"b", 1_000, 100)];
        for says in [true, false] {
            let footers: Vec<ParquetMetaData> = few.iter().map(|source| footer_of(&source.data, "").unwrap()).map(|footer| if says { footer } else { crate::room::tests::unsaid(&footer) }).collect();
            let footers: Vec<&ParquetMetaData> = footers.iter().collect();
            let whole: Vec<Arc<Window>> = few.iter().map(|source| Arc::new(Window::whole(source.data.clone()))).collect();
            let (_, again) = splice_into(Vec::new(), &footers, &["a", "b"], Shape::Otel, Together::default(), Copying::None, &mut |source, _| Ok(whole[source].clone())).unwrap();
            assert_eq!(again, if says { 200 } else { 0 });
        }
    }

    /// A row group that a merge puts together ends for what it keeps once
    /// where that is long strings, and not for names and ids.
    #[test]
    fn a_row_group_put_together_ends_for_the_long_strings_it_keeps_once() {
        for (long, ends) in [(600, true), (400, false)] {
            // 13 letters each, and 1,000 bytes a row group may keep.
            let sources = [b"abcdefghijklm", b"nopqrstuvwxyz"].map(|letters| source(&crate::room::tests::said_by_resources(Shape::Otel, letters, long, 100), ""));
            let footers = sources.each_ref().map(|source| footer_of(&source.data, "").unwrap());
            let footers: Vec<&ParquetMetaData> = footers.iter().collect();
            let layout = Layout::of(&footers, Together::default());
            assert_eq!((&layout.again, &layout.ends), (&vec![true; 2], &vec![false, true]));
            let mut once = Once::of(&footers, &layout, 1_000);
            assert_eq!(once.looked, [true; 2]);
            let mut before = |i: usize| once.ends_before(i, footers[i], 0, &Window::whole(sources[i].data.clone())).unwrap();
            assert_eq!([before(0), before(1)], [false, ends], "{long}");
            assert_eq!(once.bytes[1], (if ends { 13 } else { 26 }) * (long as u64 + 4));
            // What has room for all of it is not looked at.
            assert_eq!(Once::of(&footers, &layout, 1 << 20).looked, [false; 2]);
        }
    }

    /// A merge counts the small row groups it may write: one put together of
    /// several that keep long strings once may end before each of them
    /// ([`Once`]), and the bound of a file and the name of a full one count
    /// it as as many.
    #[test]
    fn a_merge_counts_the_row_groups_that_it_may_write() {
        // Two strings of 4.2 MB a source, none of another's: together more
        // than one row group keeps.
        let sources: Vec<Source> = (0..4u8).map(|n| source(&crate::room::tests::said_by_resources(Shape::Otel, &[b'a' + 2 * n, b'b' + 2 * n], 4_200_000, 5), "")).collect();
        let footers: Vec<ParquetMetaData> = sources.iter().map(|source| footer_of(&source.data, "").unwrap()).collect();
        let footers: Vec<&ParquetMetaData> = footers.iter().collect();
        let now = Together { most: 4, ..Together::default() };
        assert_eq!((Layout::of(&footers, now).small, Layout::small_at_most(&footers, now)), (1, 4));
        // As many are written, and the file is one that is full.
        let built = build_as(&sources, Shape::Otel, now).unwrap();
        assert_eq!(built.metadata.row_groups().iter().map(|g| g.num_rows()).collect::<Vec<_>>(), [10; 4]);
        assert!(built.full);
        // Past the bound the sources go to two files.
        let fewer = Together { most: 3, ..now };
        assert_eq!(is_full_of(&footers, fewer).map_err(|err| err.downcast::<Crowded>().unwrap().0), Err(vec![3, 1]));
    }

    /// What is put by on the disk of the server's log leaves the log the
    /// room it may still come to, and a sixteenth of the disk besides; what
    /// merges and folds under way were given of it is not given again.
    #[test]
    fn what_is_put_by_beside_the_log_leaves_the_log_its_room() {
        let _alone = BESIDE_TESTS.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        use std::sync::atomic::Ordering::Relaxed;
        const GIB: u64 = 1 << 30;
        // 16 GiB had for the log at the start, 6 free: the log may come to 8
        // and has 7; 1 is given.
        let reserve = Reserve { most: 8 * GIB, start: 16 * GIB, ..Reserve::default() };
        assert_eq!(room_beside(reserve, 6 * GIB, 7 * GIB, GIB), 3 * GIB);
        // With the log as far from its most as there is free, nothing.
        assert_eq!(room_beside(reserve, 6 * GIB, 3 * GIB, 0), 0);
        assert_eq!(room_beside(reserve, 12 * GIB, 0, 0), 3 * GIB);
        // A directory beside a log whose most is more than the disk has
        // free: a merge holds in memory what it would have put by there,
        // and is counted, once for each.
        let dir = std::env::temp_dir().join(format!("siglake-beside-log-{}", uuid::Uuid::now_v7().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        let (disk, free) = crate::wal::disk(&dir).unwrap();
        let metrics = Arc::new(crate::metrics::Metrics::default());
        BESIDE_LOG_FOR.lock().unwrap().push((dir.clone(), Reserve { most: free + disk, start: disk, ..Reserve::default() }, metrics.clone()));
        assert_eq!(room_to_put_by(&dir), Some(0));
        for n in 1..=2 {
            let (at, given) = put_by_for(Some(&dir), 1 << 20);
            assert!(at.is_none() && given.is_none());
            assert_eq!(metrics.merges_put_by_in_memory.load(Relaxed), n);
        }
        // Where the log has all it may have, the room is the free less a
        // sixteenth, and what one merge is given is not the next's.
        metrics.uncommitted_log_bytes.store(free + disk, Relaxed);
        let room = room_to_put_by(&dir).unwrap();
        assert!(room > 0, "{room} of {free}");
        let (at, given) = put_by_for(Some(&dir), room / 2);
        assert_eq!((at, PUT_BY_GIVEN.load(Relaxed)), (Some(dir.as_path()), room / 2));
        drop(given);
        assert_eq!(PUT_BY_GIVEN.load(Relaxed), 0);
        assert_eq!(metrics.merges_put_by_in_memory.load(Relaxed), 2);
        // A directory that is not beside the log has what is free.
        let elsewhere = std::env::temp_dir().join(format!("siglake-beside-none-{}", uuid::Uuid::now_v7().simple()));
        assert!(put_by_for(Some(&elsewhere), u64::MAX).0.is_some());
        // And what a merge is given there is counted as well, for the folds
        // that look at what is left.
        assert_eq!(put_by_for(Some(&elsewhere), 5 * GIB).1.map(|given| given.bytes()), Some(5 * GIB));
        BESIDE_LOG_FOR.lock().unwrap().retain(|(beside, ..)| beside != &dir);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A merge, as it is run, asks for the room beside the log for what it
    /// puts by of its index: it holds that in memory, and is counted, where
    /// the log leaves it none.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_merge_as_it_is_run_asks_for_the_room_beside_the_log() {
        use std::sync::atomic::Ordering::Relaxed;
        let dir = std::env::temp_dir().join(format!("siglake-merge-beside-{}", uuid::Uuid::now_v7().simple()));
        let spec: SinkSpec = format!("file://{}", dir.display()).parse().unwrap();
        let store = Store::open(&spec, "us-west-2").unwrap().unwrap();
        // The merge has it for as long as it runs, on threads of its own.
        let scratch: &'static std::path::Path = Box::leak(dir.join("scratch").into_boxed_path());
        std::fs::create_dir_all(scratch).unwrap();
        let ((disk, free), metrics) = (crate::wal::disk(&dir).unwrap(), Arc::new(crate::metrics::Metrics::default()));
        let mut merging = Vec::new();
        for i in 0..3 {
            let mut source = source_of_groups(&attributed(i * 3000, 3000), "time-buckets,group-counts,seg3,positions,fields,minutes", 3000);
            let sidecar = source.index.clone().unwrap();
            let (data, index) = (format!("data/s{i}.parquet"), format!("index/s{i}.puffin"));
            store.store.put(&store.key(&data), source.data.clone().into()).await.unwrap();
            store.store.put(&store.key(&index), sidecar.clone().into()).await.unwrap();
            source.file.path = store.url_for(&data);
            source.file.index = Some(IndexFile { path: store.url_for(&index), size: sidecar.len() as u64, tail: 0 });
            merging.push(MergeSource { file: source.file.clone(), kept: None });
        }
        // The log may still come to more than the disk has free.
        BESIDE_LOG_FOR.lock().unwrap().push((scratch.to_path_buf(), Reserve { most: free + disk, start: disk, ..Reserve::default() }, metrics.clone()));
        let how = Streaming { whole_index_bytes: 0, scratch: Some(scratch), ..Streaming::default() };
        let merged = merge_files_as(&store, merging, Shape::Otel, true, 4, &how).await;
        BESIDE_LOG_FOR.lock().unwrap().retain(|(beside, ..)| beside != scratch);
        merged.unwrap();
        assert_eq!(metrics.merges_put_by_in_memory.load(Relaxed), 1);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// The log's segments that are in no batch yet come to what the server
    /// holds of requests before they wait (`--max-segments`), which may be
    /// more than a sixteenth of its disk: the room keeps whichever is more.
    #[test]
    fn the_log_keeps_room_for_its_segments_in_no_batch_by_what_the_server_holds_of_requests() {
        let _alone = BESIDE_TESTS.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        use std::sync::atomic::Ordering::Relaxed;
        const MIB: u64 = 1 << 20;
        // A disk of 16 GiB, 15,120 MiB free, the log's most 8,000 MiB and
        // none of it had: with 1,280 MiB of requests before they wait, a
        // sixteenth (1,024 MiB) is less.
        let reserve = Reserve { most: 8_000 * MIB, start: 16_384 * MIB, unplaced: 1_280 * MIB, batches: 0 };
        assert_eq!(room_beside(reserve, 15_120 * MIB, 0, 0), (15_120 - 8_000 - 1_280) * MIB);
        // With 512 MiB of requests, the sixteenth is more.
        assert_eq!(room_beside(Reserve { unplaced: 512 * MIB, ..reserve }, 15_120 * MIB, 0, 0), (15_120 - 8_000 - 1_024) * MIB);
        // The same where the log is said to be beside a directory: the
        // room there is less by what the requests are past a sixteenth.
        let dir = std::env::temp_dir().join(format!("siglake-beside-unplaced-{}", uuid::Uuid::now_v7().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        let (disk, free) = crate::wal::disk(&dir).unwrap();
        let metrics = Arc::new(crate::metrics::Metrics::default());
        let most = free / 4;
        metrics.uncommitted_log_bytes.store(most, Relaxed);
        BESIDE_LOG_FOR.lock().unwrap().push((dir.clone(), Reserve { most, start: disk, unplaced: disk / 8, batches: 0 }, metrics.clone()));
        let room = room_to_put_by(&dir).unwrap();
        // What is free may change between the two looks, by a little, and
        // what other tests' merges are given makes the room less still.
        let (_, free) = crate::wal::disk(&dir).unwrap();
        let wanted = free.saturating_sub(disk / 8);
        assert!(room <= wanted + 64 * MIB, "{room} for {wanted}: the requests' room was not kept");
        BESIDE_LOG_FOR.lock().unwrap().retain(|(beside, ..)| beside != &dir);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// The sixteenth the room keeps is of what the log's disk had for it at
    /// the start, not of the disk: on a disk that other data fills, a
    /// sixteenth of the disk may be most of what is free.
    #[test]
    fn the_log_keeps_a_sixteenth_of_what_its_disk_had_for_it_at_the_start() {
        let _alone = BESIDE_TESTS.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        const MIB: u64 = 1 << 20;
        // 4,096 MiB free and nothing of the log's at the start: 256 kept.
        let reserve = Reserve { start: 4_096 * MIB, ..Reserve::default() };
        assert_eq!(room_beside(reserve, 4_096 * MIB, 0, 0), 3_840 * MIB);
        // A directory beside a log that had a quarter of what is free at
        // the start: the room is less by a sixteenth of that, not of the disk.
        let dir = std::env::temp_dir().join(format!("siglake-beside-start-{}", uuid::Uuid::now_v7().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        let (disk, free) = crate::wal::disk(&dir).unwrap();
        let start = free / 4;
        assert!(disk / 16 > start / 16 + 256 * MIB, "{disk} {free}: the disk is too full for this test");
        BESIDE_LOG_FOR.lock().unwrap().push((dir.clone(), Reserve { start, ..Reserve::default() }, Arc::new(crate::metrics::Metrics::default())));
        let room = room_to_put_by(&dir).unwrap();
        // What is free may change between the two looks, by a little.
        let (_, free) = crate::wal::disk(&dir).unwrap();
        let wanted = free - start / 16;
        assert!(room + 64 * MIB >= wanted, "{room} for {wanted}: a sixteenth of the disk ({}) was kept", disk / 16);
        BESIDE_LOG_FOR.lock().unwrap().retain(|(beside, ..)| beside != &dir);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// The log behind the workers' open batches, and behind a batch that
    /// waits for its place, is in no count: the room keeps what the batches
    /// may hold, besides the requests in no batch yet.
    #[test]
    fn the_log_keeps_room_for_what_its_workers_open_batches_may_hold() {
        const MIB: u64 = 1 << 20;
        let reserve = Reserve { batches: 2_336 * MIB, ..Reserve::default() };
        assert_eq!(room_beside(reserve, 8_192 * MIB, 0, 0), (8_192 - 2_336) * MIB);
        // As well as the requests, not whichever is more.
        assert_eq!(room_beside(Reserve { unplaced: 1_280 * MIB, ..reserve }, 8_192 * MIB, 0, 0), (8_192 - 2_336 - 1_280) * MIB);
    }

    /// Two merges that look at the room beside the log at once do not both
    /// take what only one of them may: the second looks once the first has
    /// been given its part.
    #[test]
    fn two_merges_do_not_both_take_the_room_beside_the_log_that_one_may() {
        let _alone = BESIDE_TESTS.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let dir = std::env::temp_dir().join(format!("siglake-beside-two-{}", uuid::Uuid::now_v7().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        let metrics = Arc::new(crate::metrics::Metrics::default());
        BESIDE_LOG_FOR.lock().unwrap().push((dir.clone(), Reserve::default(), metrics.clone()));
        PAUSE_AFTER_LOOK.lock().unwrap().push((dir.clone(), std::time::Duration::from_millis(300)));
        let room = room_to_put_by(&dir).unwrap();
        assert!(room > 1 << 20, "{room}");
        let bytes = room / 10 * 6;
        let on_disk: Vec<bool> = std::thread::scope(|scope| {
            let takes: Vec<_> = (0..2)
                .map(|_| {
                    scope.spawn(|| {
                        let (at, given) = put_by_for(Some(&dir), bytes);
                        // Held until both have taken theirs.
                        std::thread::sleep(std::time::Duration::from_millis(700));
                        drop(given);
                        at.is_some()
                    })
                })
                .collect();
            takes.into_iter().map(|take| take.join().unwrap()).collect()
        });
        assert!(on_disk.iter().filter(|&&on| on).count() <= 1, "{on_disk:?}: both took {bytes} of {room}");
        PAUSE_AFTER_LOOK.lock().unwrap().retain(|(paused, _)| paused != &dir);
        BESIDE_LOG_FOR.lock().unwrap().retain(|(beside, ..)| beside != &dir);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// Sources that all say the same long strings keep them once in the row
    /// group they are put together in, and end it at no source: a merge of
    /// so many of them that their bytes, counted for each, would be a row
    /// group each is one file of one row group, and is not named full.
    #[test]
    fn a_merge_of_sources_that_say_the_same_long_strings_is_one_row_group_and_not_full() {
        for (n, counted) in [(520usize, 3usize), (1_100, 5)] {
            let sources: Vec<Source> = (0..n).map(|_| source(&crate::room::tests::said_by_resources(Shape::Otel, b"ab", 8_200, 5), "")).collect();
            let footers: Vec<ParquetMetaData> = sources.iter().map(|source| footer_of(&source.data, "").unwrap()).collect();
            let footers: Vec<&ParquetMetaData> = footers.iter().collect();
            let now = Together::default();
            assert_eq!((Layout::of(&footers, now).small, Layout::small_at_most(&footers, now)), (1, counted), "{n}");
            assert_eq!(is_full_of(&footers, now).map_err(|err| format!("{err:#}")), Ok(false), "{n}");
            let built = build_as(&sources, Shape::Otel, now).unwrap();
            assert_eq!((built.metadata.num_row_groups(), built.metadata.file_metadata().num_rows(), built.full), (1, 10 * n as i64, false), "{n}");
        }
    }

    /// A file is made with 1,024 row groups that are few rows and few stored
    /// bytes and stay so for what they hold once read, and with no more:
    /// those of a longer list of sources go to as many files as hold them,
    /// each full but the last. From half as many a file is one that is taken
    /// no more. Row groups that are put together are none of them, however
    /// many the sources are.
    #[test]
    fn a_file_is_made_with_so_many_small_row_groups_and_no_more() {
        let props = writer_properties(&ParquetOptions::default(), Shape::Otel).unwrap();
        let file = |long, rows| crate::parquet_out::encode(&crate::room::tests::said_by_resources(Shape::Otel, b"a", long, rows), &props, 0, Vec::new()).unwrap().metadata;
        // 600 rows that each say a megabyte, and a hundred that say little.
        let (long, short) = (file(1 << 20, 600), file(100, 100));
        let (long, short): (&ParquetMetaData, &ParquetMetaData) = (&long, &short);
        let now = Together::default();
        assert_eq!((now.most, room::widest_read(long, 0)), (1024, Some(600 << 20)));
        let of = |footers: &[&ParquetMetaData]| is_full_of(footers, now).map_err(|err| err.downcast::<Crowded>().unwrap().0);
        for (count, made) in [(1, Ok(false)), (511, Ok(false)), (512, Ok(true)), (1024, Ok(true)), (1025, Err(vec![1024, 1])), (3000, Err(vec![1024, 1024, 952]))] {
            assert_eq!(of(&vec![long; count]), made, "{count}");
        }
        assert_eq!(of(&vec![short; 5000]), Ok(false));
        // Short ones between long ones are put together, and are one each time.
        let mixed: Vec<&ParquetMetaData> = (0..2000).map(|i| if i % 4 == 0 { long } else { short }).collect();
        assert_eq!(Layout::of(&mixed, now).small, 1000);
        assert_eq!(of(&mixed), Ok(true));
        let twice: Vec<&ParquetMetaData> = mixed.iter().chain(&mixed).copied().collect();
        let Err(files) = of(&twice) else { panic!("one file of {} small row groups", Layout::of(&twice, now).small) };
        let mut begins = 0;
        for count in &files {
            assert!(Layout::of(&twice[begins..begins + count], now).small <= 1024, "{files:?}");
            begins += count;
        }
        assert!(files.len() == 2 && begins == twice.len(), "{files:?}");
    }

    /// Commits whose row groups no merge puts together, among commits of
    /// ordinary rows, merged as they come until nothing is due: no file
    /// has more small row groups than one is made with, the merges end, the
    /// files that are full are listed apart from the others and are settled,
    /// and what is not full goes on being merged. Whether the sources are at
    /// hand or in the store, and the rows are there once each. A table that
    /// is asked to leave nothing waiting takes no full file again.
    ///
    /// So by each way in which files are put together: as commits wait, on a
    /// table that is quiet, whose earlier merged files are taken again a few
    /// at a time however few commits wait ([`to_settle`]), among them files
    /// that a program without such a bound made, and of days long past.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_table_of_row_groups_that_stay_apart_is_merged_into_files_of_so_many() {
        const MOST: usize = 8;
        let set = "time-buckets,group-counts,seg3,positions,fields,minutes";
        let how = Streaming { together: Together { held: 4_000_000, most: MOST, ..Together::default() }, ..Streaming::default() };
        let few = Policy { merge_factor: 3, max_merge_factor: 4, ..Policy::default() };
        let quiet = Policy { merge_factor: 1000, max_merge_factor: 1000, ..few };
        // Rows of one time, which are old by this as they come.
        let past = Policy { target_rows: 2, old_target_rows: 100_000, old_after_ns: -1, ..few };
        for (at_hand, policy, each) in [(true, few, Waiting::Wait), (false, few, Waiting::Wait), (true, quiet, Waiting::Settle), (true, past, Waiting::All)] {
            // The row groups of the files that are there from before.
            let earlier: &[usize] = if each == Waiting::Settle { &[12, 6, 5] } else { &[] };
            let dir = std::env::temp_dir().join(format!("siglake-merge-apart-{}", uuid::Uuid::now_v7().simple()));
            let spec: SinkSpec = format!("file://{}", dir.display()).parse().unwrap();
            let store = Store::open(&spec, "us-west-2").unwrap().unwrap();
            let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
            let (mut rows, mut merges, mut parted) = (0u64, 0, 0);
            for (at, &groups) in earlier.iter().enumerate() {
                let letters: Vec<u8> = (0..groups).map(|group| b'a' + group as u8).collect();
                let source = source_as(&crate::room::tests::said_by_resources(Shape::Otel, &letters, 100_000, 30), set, 30, true);
                assert_eq!(footer_of(&source.data, "").unwrap().num_row_groups(), groups);
                rows += source.file.rows;
                let name = format!("m-{at:032x}");
                let (data, index, sidecar) = (format!("data/{name}.parquet"), format!("index/{name}.puffin"), source.index.clone().unwrap());
                store.store.put(&store.key(&data), source.data.clone().into()).await.unwrap();
                store.store.put(&store.key(&index), sidecar.clone().into()).await.unwrap();
                let index = IndexFile { path: store.url_for(&index), size: sidecar.len() as u64, tail: crate::index::index_tail(&sidecar) };
                table.append(&[DataFile { path: store.url_for(&data), size: source.data.len() as u64, rows: source.file.rows, min_ts_ns: source.file.min_ts_ns, max_ts_ns: source.file.max_ts_ns, sorted: true, day: None, stats: None, index: Some(index), index_blob: None }], None).await.unwrap();
            }
            for commit in 0..50usize {
                // Four in five say 100 KB in each of thirty rows, and one in four is of six such files.
                let batch = if commit % 5 == 4 { batch(commit * 1000, 200) } else { crate::room::tests::said_by_resources(Shape::Otel, &[b'a' + (commit % 26) as u8], 100_000, 30) };
                let source = source(&batch, set);
                let sidecar = source.index.clone().unwrap();
                let mut files = Vec::new();
                for part in 0..if commit % 4 == 3 && commit % 5 != 4 { 6 } else { 1 } {
                    rows += source.file.rows;
                    let (data, index) = (format!("data/ab-{part:02}-{commit:06}.parquet"), format!("index/ab-{part:02}-{commit:06}.puffin"));
                    store.store.put(&store.key(&data), source.data.clone().into()).await.unwrap();
                    store.store.put(&store.key(&index), sidecar.clone().into()).await.unwrap();
                    let index = IndexFile { path: store.url_for(&index), size: sidecar.len() as u64, tail: crate::index::index_tail(&sidecar) };
                    files.push(DataFile { path: store.url_for(&data), size: source.data.len() as u64, rows: source.file.rows, min_ts_ns: source.file.min_ts_ns, max_ts_ns: source.file.max_ts_ns, sorted: true, day: None, stats: None, index: Some(index), index_blob: None });
                }
                table.append(&files, None).await.unwrap();
                for waiting in if commit == 49 { vec![each, Waiting::All, Waiting::All] } else { vec![each] } {
                    loop {
                        let listed = table.list_files().await.unwrap();
                        let tasks = plan(table.manifests().iter().cloned().zip(listed).collect(), &policy, waiting);
                        if tasks.is_empty() {
                            break;
                        }
                        merges += 1;
                        assert!(merges < 120, "merges without end");
                        for task in tasks {
                            let mut added = Vec::new();
                            for files in &task.outputs {
                                assert!(files.iter().all(|file| !crate::batch::is_full(&file.path)));
                                let mut sources = Vec::new();
                                for file in files {
                                    let kept = match at_hand {
                                        true => Some((fetch(&store, &file.path).await.unwrap(), Some(fetch(&store, &file.index.as_ref().unwrap().path).await.unwrap()))),
                                        false => None,
                                    };
                                    sources.push(MergeSource { file: file.clone(), kept });
                                }
                                let made = merge_within_as(&store, sources, Shape::Otel, true, 4, &how).await.unwrap();
                                parted += made.len() - 1;
                                added.extend(made.into_iter().map(|merged| merged.file));
                            }
                            table.replace(&task.manifests, &added).await.unwrap();
                        }
                    }
                }
                let listed = table.list_files().await.unwrap();
                assert_eq!(listed.iter().flat_map(|files| files.iter()).map(|file| file.rows).sum::<u64>(), rows);
                for files in &listed {
                    let full = files.iter().filter(|file| crate::batch::is_full(&file.path)).count();
                    assert!(full == 0 || full == files.len(), "{files:?}");
                    for file in files.iter() {
                        let footer = fetch_footer(&store, &file.path, file.size, FOOTER_READ).await.unwrap();
                        let small = footer.num_row_groups();
                        // One there from before that is more is copied by itself, once.
                        let made = !earlier.iter().enumerate().any(|(at, _)| file.path.contains(&format!("m-{at:032x}")));
                        let most = if earlier.contains(&small) { small } else { MOST };
                        assert!(!made || small <= most && (full > 0) == (small >= MOST / 2), "{small} in {}", file.path);
                        assert!(commit < 49 || each != Waiting::Wait || was_merged(&file.path));
                    }
                }
            }
            // Fifty commits: ninety row groups that stay apart, and between them the ordinary rows of ten commits.
            let listed = table.list_files().await.unwrap();
            let commits: Vec<Commit> = table.manifests().iter().cloned().zip(listed).collect();
            let files: Vec<&LiveFile> = commits.iter().flat_map(|(_, files)| files.iter()).collect();
            let full = files.iter().filter(|file| crate::batch::is_full(&file.path)).count();
            // Of old files only neighbours are put together, and a full one is none.
            let left = if each == Waiting::All { full + 1 } else { 1 };
            assert!(files.len() <= 25 + earlier.len() && files.len() - full <= left, "{full} full of {}", files.len());
            let newest = newest_ns(&commits);
            let settled = settled(commits.clone(), &policy, newest, &HashSet::new());
            assert!(settled.len() >= commits.iter().filter(|(_, files)| crate::batch::is_full(&files[0].path)).count());
            assert!(parted > 0, "no merge was of more row groups than one file is made with");
            // Of those there from before none is left that was taken with others.
            assert!(!(1..earlier.len()).any(|at| files.iter().any(|file| file.path.contains(&format!("m-{at:032x}")))));
            // Nor once their rows are of days long past.
            let old = Policy { old_target_rows: 100_000, ..policy };
            let (runs, stay, _) = old_runs(commits, &old, Waiting::All, i64::MAX, &HashSet::new(), &[]);
            assert!(full > 1 && runs.is_empty() && stay.len() >= settled.len(), "{runs:?}");
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    /// Rows of tens of bytes are merged as they were when a merge looked
    /// at rows alone: the bytes of a small row group and of a full one are
    /// far above what such row groups hold.
    #[test]
    fn short_rows_are_put_together_by_their_rows_as_before() {
        let batches = [batch(0, 5000), batch(5000, 4000), batch(9000, 2500)];
        let set = "time-buckets,group-counts,seg3,positions,fields,minutes";
        let sources = [source_of_groups(&batches[0], set, 1000), source_of_groups(&batches[1], set, 4000), source_of_groups(&batches[2], set, 500)];
        let now = Together::default();
        assert_eq!((now.small_rows, now.rows, now.small_bytes, now.bytes), (1 << 16, 1 << 18, SMALL_GROUP_BYTES, GROUP_BYTES));
        // A full one is more bytes than a small one may be, so that small
        // ones put together are no longer small.
        const { assert!(GROUP_BYTES >= 2 * SMALL_GROUP_BYTES) };
        let built = build_as(&sources, Shape::Otel, now).unwrap();
        let before = build_as(&sources, Shape::Otel, Together::by_rows(1 << 16, 1 << 18)).unwrap();
        assert_eq!(built.again_rows, 11_500);
        assert!(built.data == before.data && built.index == before.index);
    }

    #[test]
    fn a_directory_held_in_memory_is_known() {
        // Linux keeps /dev/shm in memory; /proc is no disk either, but
        // nothing can be put by there and it is not what is looked for.
        if cfg!(target_os = "linux") && std::path::Path::new("/dev/shm").is_dir() {
            assert!(in_memory(std::path::Path::new("/dev/shm")));
        }
        assert!(!in_memory(std::path::Path::new("/proc")));
        assert!(!in_memory(std::path::Path::new("/no/such/place")));
    }

    #[test]
    fn old_merges_at_once_follow_the_idle_processors() {
        use crate::merger::old_room;
        // A server told one at a time has one, whatever is idle.
        assert_eq!(old_room(1, 16.0, 0.0), 1);
        // Ingest on every processor: one. At rest: as many as allowed.
        assert_eq!(old_room(4, 16.0, 15.6), 1);
        assert_eq!(old_room(4, 16.0, 16.4), 1);
        assert_eq!(old_room(4, 16.0, 1.0), 4);
        // In between, by the processors left.
        assert_eq!(old_room(4, 16.0, 13.0), 2);
        assert_eq!(old_room(4, 16.0, 11.5), 3);
        assert_eq!(old_room(8, 4.0, 0.0), 3);
        // What a merge needs: what it holds of rows for each file it makes,
        // and of indexes the parts of the merged one on their way and what
        // is at hand of each source's.
        let file = |size: u64, index: Option<u64>| LiveFile { path: String::new(), rows: 1, size, min_ts_ns: 0, max_ts_ns: 0, sorted: true, day: None, index: index.map(|size| crate::iceberg::IndexFile { path: String::new(), size, tail: 0 }) };
        let task = Task { manifests: Vec::new(), outputs: vec![vec![file(100, Some(20)), file(50, None)]], old: true, fold: false, bound: false };
        let held = Streaming::default().held_bytes();
        assert_eq!(held, 160 << 20);
        let sent = 48 << 20;
        // And what waits its turn, wherever it is put by.
        let waits = |all: u64| all / 2;
        assert_eq!(crate::merger::need_of(&task), held + sent + 20 + waits(20));
        let task = Task { manifests: Vec::new(), outputs: vec![vec![file(100, Some(20)), file(50, None)], vec![file(7, Some(3))]], old: true, fold: false, bound: false };
        assert_eq!(crate::merger::need_of(&task), 2 * (held + sent) + 23 + waits(20) + waits(3));
        // With nowhere to put them by, the sections that wait are held, and
        // where they are put by they are counted as much, on a disk too.
        let holding = Streaming { scratch: None, ..Streaming::default() };
        assert_eq!(holding.index_held_bytes([20 << 20, 5 << 20].into_iter()), sent + 12 * ((20 << 20) / 64) + 12 * (256 << 10) + (25 << 20) / 2);
        for dir in ["/", "/dev/shm"].map(std::path::Path::new) {
            let put_by = Streaming { scratch: Some(dir), ..Streaming::default() };
            assert_eq!(put_by.index_held_bytes([700 << 20].into_iter()), sent + (48 << 20) + (350 << 20), "{}", dir.display());
        }
    }

    /// A merge that reads its sources from the store and finds their rows
    /// due a copy that no source has is made again with the copy's column:
    /// the file is the one a merge holding them whole makes, and nothing
    /// of the first try is left in the store.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_merge_from_the_store_is_made_again_for_the_copy_its_rows_are_due() {
        let dir = std::env::temp_dir().join(format!("siglake-merge-copy-{}", uuid::Uuid::now_v7().simple()));
        let spec: SinkSpec = format!("file://{}", dir.display()).parse().unwrap();
        let store = Store::open(&spec, "us-west-2").unwrap().unwrap();
        let set = "time-buckets,group-counts,seg3,positions,fields,minutes";
        // Rows no footer tells of, so that it is their reading that finds
        // them due a copy.
        let mut sources = [source_as(&brief_batch(0, 3000), set, 1000, false), source_as(&brief_batch(3000, 3000), set, 1000, false)];
        for (i, source) in sources.iter_mut().enumerate() {
            let (data, index) = (format!("data/s{i}.parquet"), format!("index/s{i}.puffin"));
            store.store.put(&store.key(&data), source.data.clone().into()).await.unwrap();
            let sidecar = source.index.clone().unwrap();
            store.store.put(&store.key(&index), sidecar.clone().into()).await.unwrap();
            source.file.path = store.url_for(&data);
            source.file.index = Some(IndexFile { path: store.url_for(&index), size: sidecar.len() as u64, tail: crate::index::index_tail(&sidecar) });
        }
        let whole = build_as(&sources, Shape::Otel, Together::default()).unwrap();
        assert!(crate::parquet_out::short_footer(&whole.metadata).is_some() && whole.again_rows == 6000);
        let in_store: Vec<MergeSource> = sources.iter().map(|s| MergeSource { file: s.file.clone(), kept: None }).collect();
        let first = merge_streamed_as(&store, in_store.clone(), Shape::Otel, true, 4, &Streaming::default(), Copying::Found).await;
        assert!(first.err().is_some_and(|err| err.downcast_ref::<WantsCopy>().is_some()));
        let files = || (std::fs::read_dir(dir.join("data")).unwrap().count(), std::fs::read_dir(dir.join("index")).unwrap().count());
        assert_eq!(files(), (2, 2));
        // A process told to make no copies is not stopped, and its file
        // has none: the one a merge holding the sources whole makes so.
        let none = merge_streamed_told(&store, in_store.clone(), Shape::Otel, true, 4, &Streaming::default(), Copying::None).await.unwrap();
        let none_data = fetch(&store, &none.file.path).await.unwrap();
        assert!(none_data == spliced_as(&sources, Together::default(), Copying::None).unwrap().0);
        assert!(crate::parquet_out::short_footer(&footer_of(&none_data, "").unwrap()).is_none() && read_all(&none_data).column_by_name(SHORT).is_none());
        assert_eq!((none.file.rows, none.again_rows, files()), (6000, 6000, (3, 3)));
        for kept in [&none.file.path, &none.file.index.as_ref().unwrap().path] {
            std::fs::remove_file(kept.strip_prefix("file://").unwrap()).unwrap();
        }
        assert_eq!(files(), (2, 2));
        let merged = merge_files(&store, in_store, Shape::Otel, true, 4).await.unwrap();
        assert!(fetch(&store, &merged.file.path).await.unwrap() == whole.data);
        assert_eq!((merged.file.rows, merged.again_rows, files()), (6000, 6000, (3, 3)));
        assert!(merged.file.stats == Some(ColumnStats::from_footer(&whole.metadata)));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// What a merge reads of the end of a source's index it lets go once the
    /// directory in it is read, and the directories once their terms are
    /// walked, before it writes its own.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_merge_lets_its_sources_directories_go() {
        use std::sync::atomic::Ordering::Relaxed;
        /// Notes at the end how many still hold the store.
        struct Holders(Store, Arc<std::sync::atomic::AtomicUsize>);
        impl Write for Holders {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                self.1.store(Arc::strong_count(&self.0.store), Relaxed);
                Ok(())
            }
        }
        let dir = std::env::temp_dir().join(format!("siglake-merge-heads-{}", uuid::Uuid::now_v7().simple()));
        let spec: SinkSpec = format!("file://{}", dir.display()).parse().unwrap();
        let store = Store::open(&spec, "us-west-2").unwrap().unwrap();
        const KEYED: &str = "time-buckets,group-counts,seg3,positions,fields,minutes,attributes";
        const UNKEYED: &str = "time-buckets,group-counts,seg3,positions,fields,minutes";
        // Two row groups of each source: a walk of six for every term, and a heap of ten.
        for (set, keyed, sources) in [(KEYED, true, 3), (UNKEYED, false, 3), (KEYED, true, 5), (UNKEYED, false, 5)] {
            assert_eq!(walked(2 * sources), sources == 3);
            let (mut indexes, mut ends) = (Vec::new(), Vec::new());
            for i in 0..sources {
                let sidecar = source_of_groups(&batch(i * 3000, 3000), set, 2000).index.unwrap();
                let index = format!("index/s{i}.puffin");
                store.store.put(&store.key(&index), sidecar.clone().into()).await.unwrap();
                let at = open_index(&store, &IndexFile { path: store.url_for(&index), size: sidecar.len() as u64, tail: crate::index::index_tail(&sidecar) }, 0).await.unwrap();
                let IndexAt::Store(remote) = &at else { panic!("an index read whole") };
                assert_eq!(remote.keys.is_some(), keyed);
                ends.push(remote.directory.clone());
                indexes.push(at);
            }
            assert!(ends.iter().all(|end| !end.is_unique()));
            let (of, runtime, holders) = (store.clone(), tokio::runtime::Handle::current(), Arc::new(std::sync::atomic::AtomicUsize::new(0)));
            let out = Box::new(Holders(store.clone(), holders.clone()));
            let before = Arc::strong_count(&store.store);
            tokio::task::spawn_blocking(move || {
                let heads: Vec<Head<'_>> = indexes.iter_mut().map(|at| Head::of(&"".into(), at, 3000, &of, &runtime, (1, 300)).unwrap()).collect();
                assert_eq!(heads.iter().map(|head| head.directory.groups.len()).sum::<usize>(), 2 * sources);
                assert!(ends.iter().all(|end| end.is_unique()), "a file's end is held with the directory read from it");
                assert_eq!(Arc::strong_count(&of.store), before + sources);
                let sent = send_merged_index(heads, Shape::Otel, out, None).unwrap();
                assert!(sent.terms > 0 && sent.wait_ns > 0);
            })
            .await
            .unwrap();
            assert_eq!(holders.load(Relaxed), before, "the sources were held while the directory was written");
        }
        std::fs::remove_dir_all(&dir).ok();
    }

    /// `sources`, which are put in the store with the index of the second
    /// changed there by `damage`, merged at hand, read by their ends and
    /// read whole: what each ends with, and that nothing was stored.
    async fn refusals(set: &str, what: &str, damage: impl Fn(&mut Vec<u8>)) -> Vec<String> {
        refusals_in(set, what, 1 << 20, damage).await
    }

    /// The same, of sources in row groups of `rows`.
    async fn refusals_in(set: &str, what: &str, rows: usize, damage: impl Fn(&mut Vec<u8>)) -> Vec<String> {
        let dir = std::env::temp_dir().join(format!("siglake-merge-refusals-{}", uuid::Uuid::now_v7().simple()));
        let spec: SinkSpec = format!("file://{}", dir.display()).parse().unwrap();
        let store = Store::open(&spec, "us-west-2").unwrap().unwrap();
        let mut sources: Vec<Source> = (0..3).map(|i| source_of_groups(&attributed(i * 3000, 3000), set, rows)).collect();
        for (i, source) in sources.iter_mut().enumerate() {
            let mut sidecar = source.index.clone().unwrap().to_vec();
            if i == 1 {
                damage(&mut sidecar);
            }
            let sidecar = Bytes::from(sidecar);
            let (data, index) = (format!("data/s{i}.parquet"), format!("index/s{i}.puffin"));
            store.store.put(&store.key(&data), source.data.clone().into()).await.unwrap();
            store.store.put(&store.key(&index), sidecar.clone().into()).await.unwrap();
            source.file.path = store.url_for(&data);
            source.file.index = Some(IndexFile { path: store.url_for(&index), size: sidecar.len() as u64, tail: 0 });
            source.index = Some(sidecar);
        }
        let mut said = Vec::new();
        for (kept, whole_index_bytes) in [(true, 0), (false, 0), (false, u64::MAX)] {
            let how = Streaming { whole_index_bytes, ..Streaming::default() };
            let merging = sources.iter().map(|s| MergeSource { file: s.file.clone(), kept: kept.then(|| (s.data.clone(), s.index.clone())) }).collect();
            said.push(format!("{:#}", merge_files_as(&store, merging, Shape::Otel, true, 4, &how).await.err().unwrap_or_else(|| panic!("{what} damaged, and merged: at hand {kept}, whole {whole_index_bytes}"))));
            let stored = |of: &str| std::fs::read_dir(dir.join(of)).unwrap().count();
            assert_eq!((stored("data"), stored("index")), (3, 3), "{said:?}");
        }
        std::fs::remove_dir_all(&dir).ok();
        said
    }

    /// Where `what` last stands in an index file: in the words at its end,
    /// which no checksum is of.
    fn last_of(file: &[u8], what: &str) -> usize {
        file.windows(what.len()).rposition(|at| at == what.as_bytes()).unwrap()
    }

    /// The files of a table all say that they hold the values of the same
    /// columns, so an index that says another is damaged. Merged with the
    /// others it made an index that said it held none, and a question that
    /// goes by a column was refused over the whole table from then on.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_merge_of_an_index_that_names_other_columns_is_refused_by_its_name() {
        let set = "time-buckets,group-counts,seg3,positions,fields,minutes";
        // Another column, and none, by one bit of either.
        for (what, bit) in [("service_name,", 1), ("fields\":\"", 0)] {
            for said in refusals(set, what, |file| {
                let at = last_of(file, what) + bit;
                file[at] ^= 1;
            })
            .await
            {
                assert!(said.contains("index/s1.puffin") && said.contains("damaged"), "{what}: {said}");
            }
        }
    }

    /// What is wrong with an index that is damaged elsewhere is said with
    /// its name, wherever a merge comes upon it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_merge_that_meets_a_damaged_index_says_which() {
        let set = "time-buckets,group-counts,seg3,positions,fields,minutes,attributes";
        let within = |file: &[u8], part: &[u8]| part.as_ptr() as usize - file.as_ptr() as usize;
        let trailer_at = |file: &[u8]| {
            let (_, blob) = index::puffin_blob(file).unwrap();
            within(file, blob) + blob.len() - TRAILER_LEN
        };
        let damages: [(&str, &dyn Fn(&mut Vec<u8>)); 6] = [
            ("the trailer", &|file| {
                let at = trailer_at(file);
                file[at + 2] ^= 1;
            }),
            ("the directory", &|file| {
                let at = trailer_at(file);
                file[at - 20] ^= 1;
            }),
            ("the terms", &|file| {
                let at = within(file, index::puffin_blob(file).unwrap().1) + 30;
                file[at] ^= 1;
            }),
            // Read before the merge has met a term of any source.
            ("the first terms", &|file| {
                let block = Head::of_file("s", &Bytes::copy_from_slice(file), 3000).unwrap().directory.groups[0].blocks[0].dict.range();
                let at = within(file, index::puffin_blob(file).unwrap().1) + (block.start + block.end) as usize / 2;
                file[at] ^= 1;
            }),
            ("the table of keys", &|file| {
                let table = index::puffin_keys(file).unwrap().unwrap().0;
                let at = within(file, table) + table.len() / 2;
                file[at] ^= 1;
            }),
            ("the buckets of keys", &|file| {
                let buckets = index::puffin_keys(file).unwrap().unwrap().1;
                assert!(buckets.len() > 1000);
                let at = within(file, buckets) + buckets.len() / 2;
                file[at] ^= 1;
            }),
        ];
        for (what, damage) in damages {
            for said in refusals(set, what, damage).await {
                assert!(said.contains("index/s1.puffin"), "{what}: {said}");
            }
        }
        // And anywhere in its terms and what they list, however far the merge has come by then.
        for eighth in 1..8 {
            let damage = |file: &mut Vec<u8>| {
                let at = within(file, index::puffin_blob(file).unwrap().1) + (trailer_at(file) - within(file, index::puffin_blob(file).unwrap().1)) * eighth / 8;
                file[at] ^= 1;
            };
            for said in refusals(set, "the terms", damage).await {
                assert!(said.contains("index/s1.puffin"), "{eighth} eighths on: {said}");
            }
        }
    }

    /// The same of a merge by the heap ([`terms_by_heap`]), as one of more
    /// row groups than [`HEAP_FROM`] goes: anywhere in the terms of an
    /// index and what they list.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_merge_by_the_heap_that_meets_a_damaged_index_says_which() {
        let set = "time-buckets,group-counts,seg3,positions,fields,minutes,attributes";
        let within = |file: &[u8], part: &[u8]| part.as_ptr() as usize - file.as_ptr() as usize;
        let trailer_at = |file: &[u8]| {
            let (_, blob) = index::puffin_blob(file).unwrap();
            within(file, blob) + blob.len() - TRAILER_LEN
        };
        // Three sources of three row groups each.
        assert!(!walked(9));
        let mut unnamed = Vec::new();
        for eighth in 1..8 {
            let damage = |file: &mut Vec<u8>| {
                let at = within(file, index::puffin_blob(file).unwrap().1) + (trailer_at(file) - within(file, index::puffin_blob(file).unwrap().1)) * eighth / 8;
                file[at] ^= 1;
            };
            for said in refusals_in(set, "the terms", 1000, damage).await {
                if !said.contains("index/s1.puffin") {
                    unnamed.push(format!("{eighth} eighths on: {said}"));
                }
            }
        }
        assert!(unnamed.is_empty(), "{unnamed:#?}");
    }

    /// The end of an index says where its directory is, with no checksum. It
    /// ends where the trailer begins, and a place that does not is refused:
    /// one that says too little had the whole index read as a directory, and
    /// one past all measure ended the program where sums are checked.
    #[test]
    fn a_directory_that_does_not_end_at_the_trailer_is_not_read() {
        let sidecar = source(&batch(0, 3000), "time-buckets,group-counts,seg3,positions,fields").index.unwrap();
        let (_, blob) = index::puffin_blob(&sidecar).unwrap();
        let (blob_at, trailer) = (blob.as_ptr() as usize - sidecar.as_ptr() as usize, Trailer::parse(blob).unwrap());
        let trailer_at = blob_at + blob.len() - TRAILER_LEN;
        let place = (0..TRAILER_LEN - 8).find(|&at| blob[blob.len() - TRAILER_LEN + at..][..8] == trailer.dir_offset.to_le_bytes()).expect("where the trailer has it");
        let (key, size) = (StorePath::from("index/s.puffin"), sidecar.len() as u64);
        let end_from = blob_at + trailer.dir_offset as usize;
        let read = |offset: u64| {
            let mut file = sidecar.to_vec();
            file[trailer_at + place..][..8].copy_from_slice(&offset.to_le_bytes());
            let file = Bytes::from(file);
            let by_end = end_of_index(&key, &file.slice(end_from..), size).map(|read| read.map(|_| ()));
            let whole = Head::of_file("s", &file, 3000).map(|_| ());
            (by_end, whole)
        };
        let (by_end, whole) = read(trailer.dir_offset);
        assert!(matches!(by_end, Ok(Ok(()))) && whole.is_ok(), "{by_end:?} {whole:?}");
        for offset in [0, trailer.dir_offset - 1, trailer.dir_offset + 1, u64::MAX, u64::MAX - trailer.dir_len + 1] {
            let (by_end, whole) = read(offset);
            for said in [by_end.map(|_| ()), whole] {
                assert!(said.as_ref().is_err_and(|said| format!("{said:#}").contains("puts its directory where it is not")), "{offset}: {said:?}");
            }
        }
    }

    /// A merge that reads its sources from the store a part at a time makes
    /// the file and the index that one holding them whole makes, byte for
    /// byte, whatever the sizes of the parts it reads and sends, and with
    /// some of its sources at hand.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_merge_that_does_not_hold_its_sources_makes_the_same_files() {
        let dir = std::env::temp_dir().join(format!("siglake-merge-streamed-{}", uuid::Uuid::now_v7().simple()));
        let spec: SinkSpec = format!("file://{}", dir.display()).parse().unwrap();
        let store = Store::open(&spec, "us-west-2").unwrap().unwrap();
        // Sources of five row groups, of one and of three: with an index of
        // words alone, and with one that holds keys besides.
        let batches = [batch(0, 9000), batch(9000, 300), batch(9300, 6000)];
        let scratch: &'static std::path::Path = Box::leak(dir.join("scratch").into_boxed_path());
        #[allow(unused_assignments)]
        let (mut sources, mut whole_size): (Vec<Source>, u64) = (Vec::new(), 0);
        for (set, keyed) in [("time-buckets,group-counts,seg3,positions,fields,minutes,attributes", true), ("time-buckets,group-counts,seg3,positions,fields,minutes", false)] {
        sources = batches.iter().map(|b| source_of_groups(b, set, 2000)).collect();
        for (i, source) in sources.iter_mut().enumerate() {
            let (data, index) = (format!("data/s{i}.parquet"), format!("index/s{i}.puffin"));
            store.store.put(&store.key(&data), source.data.clone().into()).await.unwrap();
            let sidecar = source.index.clone().unwrap();
            store.store.put(&store.key(&index), sidecar.clone().into()).await.unwrap();
            source.file.path = store.url_for(&data);
            source.file.index = Some(IndexFile { path: store.url_for(&index), size: sidecar.len() as u64, tail: crate::index::index_tail(&sidecar) });
        }
        let whole = build(&sources, Shape::Otel).unwrap();
        assert_eq!(whole.metadata.num_row_groups(), 9);
        let (whole_index, whole_terms) = whole.index.clone().unwrap();
        assert_eq!(index::puffin_keys(&whole_index).unwrap().is_some(), keyed);
        whole_size = whole.data.len() as u64;

        // An index's end is found however little the table says of where
        // its directory begins, and a small index is fetched whole.
        let (listed, file) = (sources[0].file.index.clone().unwrap(), sources[0].index.clone().unwrap());
        for tail in [0, 12, 100, listed.tail] {
            match open_index(&store, &IndexFile { tail, ..listed.clone() }, 0).await.unwrap() {
                IndexAt::Store(remote) => {
                    let (_, blob) = index::puffin_blob(&file).unwrap();
                    let trailer = Trailer::parse(blob).unwrap();
                    assert_eq!((remote.trailer, remote.keys.is_some()), (trailer, keyed), "after a first read of {tail} bytes");
                    assert!(remote.directory.as_ref() == &blob[trailer.dir_offset as usize..(trailer.dir_offset + trailer.dir_len) as usize]);
                }
                // All of it, when what was read first was all of it.
                IndexAt::Whole(all) => assert!(tail == 0 && all == file),
            }
        }
        assert!(matches!(open_index(&store, &listed, u64::MAX).await.unwrap(), IndexAt::Whole(_)));

        // A footer is read from the file's end, however little of it is
        // asked for first, and is the one read from the whole file.
        for first_read in [1, 64, 4096, 64 << 20] {
            let (file, data) = (&sources[0].file, &sources[0].data);
            let footer = fetch_footer(&store, &file.path, file.size, first_read).await.unwrap();
            let wanted = footer_of(data, &file.path).unwrap();
            assert!(format!("{footer:?}") == format!("{wanted:?}"), "the footer after a first read of {first_read} bytes");
            assert!(footer.page_index().is_some());
        }
        assert!(fetch_footer(&store, &sources[0].file.path, sources[0].file.size - 1, 64).await.is_err());

        // Indexes read from the store a few bytes at a time and a few
        // thousand, and whole; the sections that wait held in memory and
        // put by in files.
        let tiny = Streaming { part_bytes: 1, ahead_bytes: 1, upload_bytes: 1000, uploads: 2, index_upload_bytes: 1000, index_uploads: 2, whole_index_bytes: 0, index_step_bytes: (1, 300), together: Together::NONE, scratch: None };
        let small = Streaming { part_bytes: 96 << 10, ahead_bytes: 200 << 10, upload_bytes: 64 << 10, uploads: 3, index_upload_bytes: 64 << 10, index_uploads: 3, whole_index_bytes: 0, index_step_bytes: (4 << 10, 16 << 10), together: Together::NONE, scratch: Some(scratch) };
        for (how, kept) in [(tiny, [false, false, false]), (small, [false, false, false]), (Streaming { together: Together::NONE, ..Streaming::default() }, [false, false, false]), (small, [false, true, false]), (tiny, [true, false, true])] {
            let named = format!("{how:?} with {kept:?} at hand");
            let merging: Vec<MergeSource> = sources.iter().zip(kept).map(|(s, kept)| MergeSource { file: s.file.clone(), kept: kept.then(|| (s.data.clone(), s.index.clone())) }).collect();
            let merged = merge_streamed(&store, merging, Shape::Otel, true, 4, &how).await.unwrap();
            let data = fetch(&store, &merged.file.path).await.unwrap();
            assert!(data == whole.data, "the file of {named}");
            let index = merged.file.index.as_ref().expect("an index");
            let stored = fetch(&store, &index.path).await.unwrap();
            assert!(stored.as_ref() == whole_index.as_slice(), "the index of {named}");
            assert_eq!((index.size, index.tail), (whole_index.len() as u64, crate::index::index_tail(&whole_index)), "{named}");
            // What the table is told of the file is what its footer says.
            assert!(merged.file.stats == Some(ColumnStats::from_footer(&whole.metadata)), "the statistics of {named}");
            assert_eq!(
                (merged.file.rows, merged.file.size, merged.sources, merged.from_memory, merged.index_bytes, merged.terms),
                (15_300, whole.data.len() as u64, 3, kept.iter().filter(|kept| **kept).count(), whole_index.len() as u64, whole_terms),
                "{named}"
            );
        }
        }
        // Nothing put by is left behind.
        assert_eq!(std::fs::read_dir(scratch).unwrap().count(), 0);

        // On the defaults those row groups, of 2,000 rows, are small, and
        // are written again as one: the same file whether its sources are
        // at hand, which does not go to the store for them, or not.
        let again = build_as(&sources, Shape::Otel, Together::default()).unwrap();
        assert_eq!((again.metadata.num_row_groups(), again.again_rows), (1, 15_300));
        assert!((again.data.len() as u64) < whole_size, "one row group of {} bytes and nine of {whole_size}", again.data.len());
        let at_hand: Vec<MergeSource> = sources.iter().map(|s| MergeSource { file: s.file.clone(), kept: Some((s.data.clone(), s.index.clone())) }).collect();
        let merged = merge_files(&store, at_hand, Shape::Otel, true, 4).await.unwrap();
        assert_eq!((merged.from_memory, merged.file.size, merged.again_rows), (3, again.data.len() as u64, 15_300));
        let not_at_hand: Vec<MergeSource> = sources.iter().map(|s| MergeSource { file: s.file.clone(), kept: None }).collect();
        let merged = merge_streamed(&store, not_at_hand, Shape::Otel, true, 4, &Streaming::default()).await.unwrap();
        assert!(fetch(&store, &merged.file.path).await.unwrap() == again.data);
        assert_eq!((merged.file.size, merged.again_rows), (again.data.len() as u64, 15_300));
        // A merge whose index cannot be made leaves no file, though its rows
        // had all been sent; nor does one whose sources are not all there.
        let files = || (std::fs::read_dir(dir.join("data")).unwrap().count(), std::fs::read_dir(dir.join("index")).unwrap().count());
        let before = files();
        let in_store = || -> Vec<MergeSource> { sources.iter().map(|s| MergeSource { file: s.file.clone(), kept: None }).collect() };
        std::fs::write(dir.join("index/s2.puffin"), b"not an index of anything").unwrap();
        assert!(merge_files(&store, in_store(), Shape::Otel, true, 4).await.is_err());
        assert_eq!(files(), before);
        std::fs::remove_file(dir.join("data/s1.parquet")).unwrap();
        assert!(merge_files(&store, in_store(), Shape::Otel, true, 4).await.is_err());
        assert_eq!(files(), (before.0 - 1, before.1));
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A store that takes of an upload in parts what S3 takes, 10,000
    /// parts, and refuses the next as S3 does; and that keeps, of each
    /// upload that ended, its object, the parts it was sent, the bytes of
    /// the largest, and whether it was finished and not given up.
    #[derive(Debug)]
    struct Parted {
        inner: Arc<dyn object_store::ObjectStore>,
        ended: Arc<std::sync::Mutex<Vec<(String, u64, usize, bool)>>>,
        refused: Arc<std::sync::atomic::AtomicU64>,
        /// While this says false no part lands: each stays on its way.
        open: Arc<tokio::sync::watch::Sender<bool>>,
        /// An object asked for that is answered only once some upload has
        /// a part on its way.
        late: std::sync::Mutex<Option<StorePath>>,
        /// The uploads begun, and the parts they have been given.
        begun: std::sync::atomic::AtomicU64,
        given: Arc<std::sync::atomic::AtomicU64>,
        /// What the merges of old files were counted to need together when
        /// each upload was begun, on the task that began it ([`NEEDED`]).
        needed: std::sync::Mutex<Vec<Option<u64>>>,
        /// The upload, counted among those begun, that the store does not
        /// begin, and the one at whose beginning no part lands any more
        /// (`open` says false): none at zero.
        refuse_at: std::sync::atomic::AtomicU64,
        shut_at: std::sync::atomic::AtomicU64,
    }

    impl Parted {
        /// `store` with its objects behind such a store, and that store.
        fn over(store: &Store) -> (Store, Arc<Parted>) {
            let parted = Arc::new(Parted { inner: store.store.clone(), ended: Default::default(), refused: Default::default(), open: Arc::new(tokio::sync::watch::channel(true).0), late: Default::default(), begun: Default::default(), given: Default::default(), needed: Default::default(), refuse_at: Default::default(), shut_at: Default::default() });
            (Store { store: parted.clone(), ..store.clone() }, parted)
        }

        /// The uploads that have ended since this was last asked, those of
        /// data files and then those of indexes, each in the order they
        /// ended: without the objects' names.
        fn ended(&self) -> (Vec<(u64, usize, bool)>, Vec<(u64, usize, bool)>) {
            let ended = std::mem::take(&mut *self.ended.lock().unwrap());
            let of = |kind: &str| ended.iter().filter(|(object, ..)| object.contains(kind)).map(|&(_, parts, largest, finished)| (parts, largest, finished)).collect();
            (of("/data/"), of("/index/"))
        }

        fn refused(&self) -> u64 {
            self.refused.load(std::sync::atomic::Ordering::Relaxed)
        }
    }

    impl std::fmt::Display for Parted {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "parted({})", self.inner)
        }
    }

    #[async_trait::async_trait]
    impl object_store::ObjectStore for Parted {
        async fn put_opts(&self, location: &StorePath, payload: object_store::PutPayload, opts: object_store::PutOptions) -> object_store::Result<object_store::PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(&self, location: &StorePath, opts: object_store::PutMultipartOptions) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            let upload = self.inner.put_multipart_opts(location, opts).await?;
            let begun = self.begun.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
            self.needed.lock().unwrap().push(NEEDED.try_with(|needed| needed.load(std::sync::atomic::Ordering::Relaxed)).ok());
            if begun == self.refuse_at.load(std::sync::atomic::Ordering::Relaxed) {
                let mut upload = upload;
                let _ = upload.abort().await;
                return Err(object_store::Error::Generic { store: "parted", source: "no upload is begun".into() });
            }
            if begun == self.shut_at.load(std::sync::atomic::Ordering::Relaxed) {
                self.open.send_replace(false);
            }
            Ok(Box::new(PartedUpload { upload, of: format!("/{location}"), parts: 0, largest: 0, ended: self.ended.clone(), refused: self.refused.clone(), open: self.open.clone(), given: self.given.clone() }))
        }

        async fn get_opts(&self, location: &StorePath, options: object_store::GetOptions) -> object_store::Result<object_store::GetResult> {
            if self.late.lock().unwrap().as_ref() == Some(location) {
                while self.given.load(std::sync::atomic::Ordering::Relaxed) == 0 {
                    tokio::time::sleep(std::time::Duration::from_millis(2)).await;
                }
            }
            self.inner.get_opts(location, options).await
        }

        fn delete_stream(&self, locations: futures_util::stream::BoxStream<'static, object_store::Result<StorePath>>) -> futures_util::stream::BoxStream<'static, object_store::Result<StorePath>> {
            self.inner.delete_stream(locations)
        }

        fn list(&self, prefix: Option<&StorePath>) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(&self, prefix: Option<&StorePath>) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(&self, from: &StorePath, to: &StorePath, options: object_store::CopyOptions) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    #[derive(Debug)]
    struct PartedUpload {
        upload: Box<dyn object_store::MultipartUpload>,
        of: String,
        parts: u64,
        largest: usize,
        ended: Arc<std::sync::Mutex<Vec<(String, u64, usize, bool)>>>,
        refused: Arc<std::sync::atomic::AtomicU64>,
        open: Arc<tokio::sync::watch::Sender<bool>>,
        given: Arc<std::sync::atomic::AtomicU64>,
    }

    #[async_trait::async_trait]
    impl object_store::MultipartUpload for PartedUpload {
        fn put_part(&mut self, data: object_store::PutPayload) -> object_store::UploadPart {
            if self.parts == 10_000 {
                self.refused.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let refused = object_store::Error::Generic { store: "parted", source: "InvalidArgument: Part number must be an integer between 1 and 10000, inclusive: 10001".into() };
                return Box::pin(async move { Err(refused) });
            }
            self.parts += 1;
            self.given.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            self.largest = self.largest.max(data.content_length());
            let (part, mut open) = (self.upload.put_part(data), self.open.subscribe());
            Box::pin(async move {
                let _ = open.wait_for(|open| *open).await;
                part.await
            })
        }

        async fn complete(&mut self) -> object_store::Result<object_store::PutResult> {
            let put = self.upload.complete().await?;
            self.ended.lock().unwrap().push((self.of.clone(), self.parts, self.largest, true));
            Ok(put)
        }

        async fn abort(&mut self) -> object_store::Result<()> {
            self.ended.lock().unwrap().push((self.of.clone(), self.parts, self.largest, false));
            self.upload.abort().await
        }
    }

    /// `siglake merge` merges several groups of commits at once and lets
    /// go of the others at the first that fails. What those were sending
    /// is ended or given up by tasks of its own, begun as they are let go
    /// of, and the command waits for them before it ends: a process that
    /// ended under them left their parts in the store.
    #[tokio::test]
    async fn a_merge_command_that_fails_waits_for_what_its_other_merges_were_sending() {
        let dir = std::env::temp_dir().join(format!("siglake-merge-fails-{}", uuid::Uuid::now_v7().simple()));
        let spec: SinkSpec = format!("file://{}", dir.display()).parse().unwrap();
        let store = Store::open(&spec, "us-west-2").unwrap().unwrap();
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        // Four commits of two files each: two merges, of two commits each.
        for commit in 0..4usize {
            let mut files = Vec::new();
            for worker in 0..2usize {
                let source = source(&batch(commit * 2000 + worker * 1000, 1000), "time-buckets,group-counts,seg3");
                let (data, index) = (format!("data/{commit}-{worker}.parquet"), format!("index/{commit}-{worker}.puffin"));
                store.store.put(&store.key(&data), source.data.clone().into()).await.unwrap();
                let sidecar = source.index.clone().unwrap();
                store.store.put(&store.key(&index), sidecar.clone().into()).await.unwrap();
                files.push(DataFile {
                    path: store.url_for(&data),
                    size: source.data.len() as u64,
                    rows: 1000,
                    min_ts_ns: source.file.min_ts_ns,
                    max_ts_ns: source.file.max_ts_ns,
                    sorted: true,
                    day: None,
                    stats: None,
                    index: Some(IndexFile { path: store.url_for(&index), size: sidecar.len() as u64, tail: crate::index::index_tail(&sidecar) }),
                    index_blob: None,
                });
            }
            table.append(&files, None).await.unwrap();
        }
        // A source of the first merge is gone, and the store says so only
        // once the other merge has a part on its way. No part lands until
        // the command's own work is over.
        let gone = store.key("data/0-0.parquet");
        store.store.delete(&gone).await.unwrap();
        let (store, parted) = Parted::over(&store);
        *parted.late.lock().unwrap() = Some(gone);
        parted.open.send_replace(false);
        let args = MergeArgs { table: spec, region: "us-west-2".to_string(), shape: Shape::Otel, partition: Partition::None, target_rows: 4000, merge_factor: 10, max_merge_factor: 12, min_level_rows: 100_000, old_target_rows: 0, old_after_secs: 86_400.0, max_file_gib: 0.0, no_leftovers: false, jobs: 2, fetches: 4, no_column_stats: false, dry_run: false, threads: None };
        // The parts land once the file of the merge that is let go of
        // has been given up. That is after the command's own work is
        // over: the merge is let go of as that work fails, and its file is
        // given up when the wait for its parts has run out.
        let opens = {
            let parted = parted.clone();
            tokio::spawn(async move {
                while !parted.ended.lock().unwrap().iter().any(|(object, _, _, finished)| object.contains("/data/") && !finished) {
                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                }
                parted.open.send_replace(true);
            })
        };
        // The command itself, as `siglake merge` runs it.
        let failed = merge_command(store.clone(), &args).await.unwrap_err();
        // The other merge was let go of as it ended its index, its file
        // still to be ended: the index was ended by itself and the file
        // given up, and both had been when the command was over.
        let begun = parted.begun.load(std::sync::atomic::Ordering::Relaxed);
        let (files, indexes) = parted.ended();
        // Where nothing was given up the parts are held back still, and
        // what is asked below says so: there is nothing to wait for.
        opens.abort();
        assert!(format!("{failed:#}").contains("0-0.parquet"), "{failed:#}");
        assert_eq!((begun, files.iter().map(|ended| ended.2).collect::<Vec<_>>(), indexes.iter().map(|ended| ended.2).collect::<Vec<_>>()), (2, vec![false], vec![true]), "{files:?} {indexes:?}");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// The parts a merged file and a merged index are sent in are the
    /// settings' own while 10,000 of them hold twice the sources' bytes,
    /// and larger past that: never more parts than an upload may have for
    /// what is up to twice the sources or the store's largest object,
    /// never a part of more than a part may be, and fewer at once as they
    /// grow, so that what a merge holds of them is bounded.
    #[test]
    fn the_parts_of_a_merged_file_are_as_large_as_its_sources_ask() {
        const MIB: u64 = 1 << 20;
        const GIB: u64 = 1 << 30;
        const TIB: u64 = 1 << 40;
        let how = Streaming::default();
        assert_eq!((how.upload_bytes as u64, how.uploads, how.index_upload_bytes as u64, how.index_uploads, how.ahead_bytes), (16 * MIB, 4, 8 * MIB, 4, 64 * MIB));
        let sized = |data: u64, index: u64| how.sized(data, index);
        let parts = |sized: &Streaming| (sized.upload_bytes as u64, sized.uploads, sized.index_upload_bytes as u64, sized.index_uploads);
        // Nothing to write, and whatever 10,000 parts of 16 MiB and of 8 MiB
        // hold twice over: as before.
        assert_eq!(parts(&sized(0, 0)), (16 * MIB, 4, 8 * MIB, 4));
        assert_eq!(parts(&sized(5_000 * 16 * MIB, 5_000 * 8 * MIB)), (16 * MIB, 4, 8 * MIB, 4));
        // A byte more, and the parts are larger.
        assert_eq!(parts(&sized(5_000 * 16 * MIB + 1, 5_000 * 8 * MIB + 1)), (16 * MIB + 1, 3, 8 * MIB + 1, 3));
        // 156.25 GiB is what 10,000 parts of 16 MiB hold: a byte under it
        // went in them, a byte over it did not. Both do now, and so does
        // twice as much.
        let limit = 10_000 * 16 * MIB;
        assert_eq!(limit, 15_625 * GIB / 100);
        assert!((limit - 1).div_ceil(16 * MIB) == 10_000 && (limit + 1).div_ceil(16 * MIB) == 10_001);
        assert_eq!(parts(&sized(limit - 1, 0)), (32 * MIB, 2, 8 * MIB, 4));
        assert_eq!(parts(&sized(limit + 1, 0)), (32 * MIB + 1, 2, 8 * MIB, 4));
        assert_eq!(((limit + 1).div_ceil(32 * MIB + 1), (2 * (limit + 1)).div_ceil(32 * MIB + 1)), (5_000, 10_000));
        // The index the same, at half of it.
        assert_eq!(parts(&sized(0, limit / 2 + 1)), (16 * MIB, 4, 16 * MIB + 1, 2));
        // What a merge holds of rows, for sources of 100 GiB, of 300 GiB,
        // of 1 TiB and of the largest object: 160 MiB before, whatever the
        // sources, where 10,000 parts of 16 MiB held the file.
        assert_eq!(how.held_bytes(), 160 * MIB);
        for (sources, part_bytes, at_once, held) in [
            (100 * GIB, 21_474_837, 2, 64 * MIB + 4 * 21_474_837),
            (300 * GIB, 64_424_510, 2, 64 * MIB + 4 * 64_424_510),
            (TIB, 219_902_326, 2, 64 * MIB + 4 * 219_902_326),
            (5 * TIB, 549_755_814, 2, 64 * MIB + 4 * 549_755_814),
            (u64::MAX, 549_755_814, 2, 64 * MIB + 4 * 549_755_814),
        ] {
            let sized = sized(sources, sources / 4);
            assert_eq!((sized.upload_bytes as u64, sized.uploads, sized.held_bytes()), (part_bytes, at_once, held), "sources of {sources} bytes");
            // The rest is as it was.
            assert_eq!((sized.part_bytes, sized.ahead_bytes, sized.whole_index_bytes, sized.together), (how.part_bytes, how.ahead_bytes, how.whole_index_bytes, how.together));
        }
        assert_eq!((5 * TIB).div_ceil(549_755_814), 10_000);
        // Whatever the sources: parts no smaller than the settings', none
        // over 5 GiB, 10,000 or fewer of them for twice the sources or for
        // the largest object a store takes, as few at once as keeps what is
        // held to what the settings held or to four parts, and the same
        // when it is asked twice.
        let mut all = vec![0, 1, limit / 2 - 1, limit / 2, limit / 2 + 1, limit - 1, limit, limit + 1, 5 * TIB - 1, 5 * TIB, 5 * TIB + 1, u64::MAX / 2, u64::MAX];
        all.extend((0..64).flat_map(|shift| [(1u64 << shift) - 1, 1 << shift, (1 << shift) + 12_345]));
        all.extend((1..400).map(|n| n * 13 * GIB + n));
        for (base, uploads) in [(16 * MIB, 4usize), (8 * MIB, 4), (16 * MIB, 1), (16 * MIB, 2), (16 * MIB, 16), (1000, 3), (1, 1), (6 * GIB, 4)] {
            let how = Streaming { upload_bytes: base as usize, uploads, ..how };
            for &sources in &all {
                let sized = how.sized(sources, 0);
                let (bytes, at_once) = (sized.upload_bytes as u64, sized.uploads as u64);
                let named = format!("sources of {sources} bytes, parts of {base}, {uploads} at once: parts of {bytes}, {at_once} at once");
                assert!(bytes >= base.min(5 * GIB) && bytes <= 5 * GIB, "{named}");
                assert!(sources.saturating_mul(2).min(5 * TIB).div_ceil(bytes) <= 10_000, "{named}");
                assert!((1..=uploads as u64).contains(&at_once), "{named}");
                assert!((at_once + 2) * bytes <= ((uploads as u64 + 2) * base).max(4 * bytes), "{named}");
                assert_eq!(parts(&sized.sized(sources, 0)), parts(&sized), "{named}");
            }
        }
        // The same by what a table says of a merge's sources, and so what
        // the merges of old files under way are counted to need.
        let file = |size: u64, index: Option<u64>| LiveFile { path: String::new(), rows: 1, size, min_ts_ns: 0, max_ts_ns: 0, sorted: true, day: None, index: index.map(|size| crate::iceberg::IndexFile { path: String::new(), size, tail: 0 }) };
        let files = vec![file(200 * GIB, Some(30 * GIB)), file(100 * GIB, None), file(0, Some(20 * GIB))];
        let of_files = how.sized_for(files.iter());
        assert_eq!(parts(&of_files), parts(&sized(300 * GIB, 50 * GIB)));
        assert_eq!(parts(&of_files), (64_424_510, 2, 10_737_419, 2));
        let task = Task { manifests: Vec::new(), outputs: vec![files.clone(), vec![file(100, Some(20))]], old: true, fold: false, bound: false };
        let index_sizes = || files.iter().filter_map(|file| file.index.as_ref().map(|index| index.size));
        assert_eq!(crate::merger::need_of(&task), of_files.held_bytes() + of_files.index_held_bytes(index_sizes()) + how.held_bytes() + how.index_held_bytes([20].into_iter()));
        assert_eq!(how.index_held_bytes(index_sizes()) - of_files.index_held_bytes(index_sizes()), 48 * MIB - 4 * 10_737_419);

        // A merge whose file outgrew its parts is made again in parts that
        // hold the largest object, for what outgrew them: and not a third
        // time.
        let of_file = Outgrown { data: true, index: false };
        let larger = of_files.regrown(of_file).unwrap();
        assert_eq!(parts(&larger), (549_755_814, 2, 10_737_419, 2));
        assert!(larger.regrown(of_file).is_none());
        let both = how.regrown(Outgrown { data: true, index: true }).unwrap();
        assert_eq!(parts(&both), (549_755_814, 2, 549_755_814, 2));
        assert!(both.regrown(Outgrown { data: true, index: true }).is_none() && larger.regrown(Outgrown { data: false, index: true }).is_some());
        assert_eq!(parts(&Streaming { uploads: 1, ..how }.regrown(of_file).unwrap()), (549_755_814, 1, 8 * MIB, 4));
    }

    /// A merge whose file and whose index would each be more parts than an
    /// upload may have, in parts of the size its settings give, sends them
    /// in larger parts: 10,000 or fewer each, through a store that refuses
    /// the 10,001st as S3 does, and the file and the index are the ones a
    /// merge holding its sources whole makes.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_merge_sends_its_file_in_no_more_parts_than_an_upload_may_have() {
        let dir = std::env::temp_dir().join(format!("siglake-merge-parts-{}", uuid::Uuid::now_v7().simple()));
        let spec: SinkSpec = format!("file://{}", dir.display()).parse().unwrap();
        let (store, parted) = Parted::over(&Store::open(&spec, "us-west-2").unwrap().unwrap());
        let set = "time-buckets,group-counts,seg3,positions,fields,minutes";
        let mut sources: Vec<Source> = [batch(0, 9000), batch(9000, 300), batch(9300, 6000)].iter().map(|b| source_of_groups(b, set, 2000)).collect();
        for (i, source) in sources.iter_mut().enumerate() {
            let (data, index) = (format!("data/s{i}.parquet"), format!("index/s{i}.puffin"));
            store.store.put(&store.key(&data), source.data.clone().into()).await.unwrap();
            let sidecar = source.index.clone().unwrap();
            store.store.put(&store.key(&index), sidecar.clone().into()).await.unwrap();
            source.file.path = store.url_for(&data);
            source.file.index = Some(IndexFile { path: store.url_for(&index), size: sidecar.len() as u64, tail: crate::index::index_tail(&sidecar) });
        }
        let whole = build(&sources, Shape::Otel).unwrap();
        let (whole_index, _) = whole.index.clone().unwrap();
        let (data_bytes, index_bytes) = (whole.data.len() as u64, whole_index.len() as u64);
        // Settings by which the file and the index are 25,000 parts each.
        let (upload_bytes, index_upload_bytes) = ((data_bytes / 25_000) as usize, (index_bytes / 25_000) as usize);
        assert!(upload_bytes > 0 && index_upload_bytes > 0);
        assert!(data_bytes > 10_000 * upload_bytes as u64 && index_bytes > 10_000 * index_upload_bytes as u64);
        let how = Streaming { part_bytes: 96 << 10, ahead_bytes: 200 << 10, upload_bytes, uploads: 3, index_upload_bytes, index_uploads: 3, whole_index_bytes: 0, index_step_bytes: (4 << 10, 16 << 10), together: Together::NONE, scratch: None };
        let in_store = || -> Vec<MergeSource> { sources.iter().map(|s| MergeSource { file: s.file.clone(), kept: None }).collect() };
        let sized = how.sized_for(sources.iter().map(|s| &s.file));

        let merged = merge_streamed(&store, in_store(), Shape::Otel, true, 4, &how).await.unwrap();
        assert!(fetch(&store, &merged.file.path).await.unwrap() == whole.data);
        let index = merged.file.index.as_ref().expect("an index");
        assert!(fetch(&store, &index.path).await.unwrap().as_ref() == whole_index.as_slice());
        // One upload of each, finished, in the parts the sources asked for:
        // none refused, and nothing made a second time.
        let (data, indexes) = parted.ended();
        assert_eq!(data, [(data_bytes.div_ceil(sized.upload_bytes as u64), sized.upload_bytes, true)]);
        assert_eq!(indexes, [(index_bytes.div_ceil(sized.index_upload_bytes as u64), sized.index_upload_bytes, true)]);
        assert!((2..=10_000).contains(&data[0].0) && (2..=10_000).contains(&indexes[0].0), "{data:?} {indexes:?}");
        assert!(sized.upload_bytes > upload_bytes && sized.index_upload_bytes > index_upload_bytes);
        assert_eq!(parted.refused(), 0);
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A merge whose file, or whose index, comes to more than its sources
    /// said, and so to more than 10,000 of the parts it is sent in, stops
    /// at the ten-thousandth and is made again in parts that hold whatever
    /// a store takes: the store refuses nothing, nothing of the first try
    /// is left in it, and the file and the index are the ones a merge
    /// holding its sources whole makes.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_merge_whose_file_outgrows_its_parts_is_made_again_in_larger_ones() {
        use std::sync::atomic::Ordering::Relaxed;
        let dir = std::env::temp_dir().join(format!("siglake-merge-outgrown-{}", uuid::Uuid::now_v7().simple()));
        let spec: SinkSpec = format!("file://{}", dir.display()).parse().unwrap();
        let (store, parted) = Parted::over(&Store::open(&spec, "us-west-2").unwrap().unwrap());
        let set = "time-buckets,group-counts,seg3,positions,fields,minutes";
        let mut sources: Vec<Source> = [batch(0, 9000), batch(9000, 300), batch(9300, 6000)].iter().map(|b| source_of_groups(b, set, 2000)).collect();
        for (i, source) in sources.iter_mut().enumerate() {
            let sidecar = source.index.clone().unwrap();
            source.file.path = store.url_for(&format!("data/s{i}.parquet"));
            source.file.index = Some(IndexFile { path: store.url_for(&format!("index/s{i}.puffin")), size: sidecar.len() as u64, tail: crate::index::index_tail(&sidecar) });
        }
        let whole = build(&sources, Shape::Otel).unwrap();
        let (whole_index, _) = whole.index.clone().unwrap();
        let (data_bytes, index_bytes) = (whole.data.len() as u64, whole_index.len() as u64);
        // Sources at hand, of which the table says next to nothing: a byte
        // each, where they are hundreds of thousands.
        let said_small = || -> Vec<MergeSource> {
            sources
                .iter()
                .map(|s| MergeSource { file: LiveFile { size: 1, index: s.file.index.clone().map(|index| IndexFile { size: 1, ..index }), ..s.file.clone() }, kept: Some((s.data.clone(), s.index.clone())) })
                .collect()
        };
        let files = || (std::fs::read_dir(dir.join("data")).map_or(0, |files| files.count()), std::fs::read_dir(dir.join("index")).map_or(0, |files| files.count()));
        let roomy = Streaming { part_bytes: 96 << 10, ahead_bytes: 200 << 10, upload_bytes: 64 << 10, uploads: 3, index_upload_bytes: 64 << 10, index_uploads: 3, whole_index_bytes: 0, index_step_bytes: (4 << 10, 16 << 10), together: Together::NONE, scratch: None };
        let (small, small_index) = ((data_bytes / 25_000) as usize, (index_bytes / 25_000) as usize);
        assert!(small > 0 && small_index > 0);
        let enough = 549_755_814;

        // The file outgrows its parts, and then the index its own.
        for (how, of_file) in [(Streaming { upload_bytes: small, ..roomy }, true), (Streaming { index_upload_bytes: small_index, ..roomy }, false)] {
            // Made once, in the parts given, it ends there: nothing stored.
            let first = merge_streamed_in(&store, said_small(), Shape::Otel, true, 4, &how, Copying::None).await;
            let outgrown = first.err().and_then(|err| err.downcast_ref::<Outgrown>().copied());
            assert_eq!(outgrown, Some(Outgrown { data: of_file, index: !of_file }));
            let (data, indexes) = parted.ended();
            let (gave_up, went_on) = if of_file { (&data, &indexes) } else { (&indexes, &data) };
            assert_eq!(gave_up.as_slice(), [(10_000, if of_file { small } else { small_index }, false)]);
            assert!(matches!(went_on.as_slice(), [(_, _, false)]), "{went_on:?}");
            assert_eq!((files(), parted.refused()), ((0, 0), 0));

            // Made again, it holds four of the largest parts where it was
            // counted to hold five of its own: that much more is counted
            // with what the merges of old files need together while it
            // is made again, and no longer.
            let needed = Arc::new(std::sync::atomic::AtomicU64::new(7));
            parted.needed.lock().unwrap().clear();
            let merged = NEEDED.scope(needed.clone(), merge_streamed_told(&store, said_small(), Shape::Otel, true, 4, &how, Copying::None)).await.unwrap();
            let more = 4 * enough - 5 * if of_file { small } else { small_index } as u64;
            assert_eq!(*parted.needed.lock().unwrap(), [Some(7), Some(7), Some(7 + more), Some(7 + more)]);
            assert_eq!(needed.load(std::sync::atomic::Ordering::Relaxed), 7);
            assert!(fetch(&store, &merged.file.path).await.unwrap() == whole.data);
            let index = merged.file.index.as_ref().expect("an index");
            assert!(fetch(&store, &index.path).await.unwrap().as_ref() == whole_index.as_slice());
            assert_eq!((merged.file.rows, merged.file.size, merged.index_bytes), (15_300, data_bytes, index_bytes));
            // The first try given up at its ten-thousandth part, and the
            // second finished: what had outgrown its parts in one part,
            // the other in the parts it had.
            let (data, indexes) = parted.ended();
            let (outgrew, other, other_bytes) = if of_file { (&data, &indexes, index_bytes) } else { (&indexes, &data, data_bytes) };
            assert_eq!(outgrew.as_slice(), [(10_000, if of_file { small } else { small_index }, false), (1, if of_file { data_bytes } else { index_bytes } as usize, true)]);
            assert!(matches!(other.as_slice(), [(_, _, false), (parts, largest, true)] if *parts == other_bytes.div_ceil(64 << 10) && *largest <= 64 << 10), "{other:?}");
            assert!((if of_file { data_bytes } else { index_bytes }) < enough);
            assert_eq!((files(), parted.refused()), ((1, 1), 0));
            for kept in [&merged.file.path, &index.path] {
                std::fs::remove_file(kept.strip_prefix("file://").unwrap()).unwrap();
            }

            // Made again and failing, it is counted no longer either: of
            // the second try the store does not begin an upload.
            parted.refuse_at.store(parted.begun.load(Relaxed) + 3, Relaxed);
            let failed = NEEDED.scope(needed.clone(), merge_streamed_told(&store, said_small(), Shape::Otel, true, 4, &how, Copying::None)).await;
            parted.refuse_at.store(0, Relaxed);
            assert!(failed.is_err_and(|err| format!("{err:#}").contains("no upload is begun")), "a merge was made of which an upload was not begun");
            assert_eq!((parted.needed.lock().unwrap().last().copied(), needed.load(Relaxed)), (Some(Some(7 + more)), 7));
            assert_eq!(store.uploads_settled().await, None);
            parted.ended();
            assert_eq!(files(), (0, 0));

            // Nor when it is let go of while it is made again, as a
            // table that is closed lets go of it: no part of the second
            // try lands, and the merge is dropped where it is. It is
            // counted until the threads of that try have ended, of which
            // the one that writes the index is held.
            let held = crate::stops::hold("the index of a merge", dir.to_str().unwrap(), 2);
            let shut = parted.begun.load(Relaxed) + 3;
            parted.shut_at.store(shut, Relaxed);
            let mut again = Box::pin(NEEDED.scope(needed.clone(), merge_streamed_told(&store, said_small(), Shape::Otel, true, 4, &how, Copying::None)));
            let began = Instant::now();
            while parted.begun.load(Relaxed) < shut || began.elapsed() < std::time::Duration::from_millis(100) {
                assert!(began.elapsed() < std::time::Duration::from_secs(60), "the merge was not made again");
                tokio::select! {
                    biased;
                    _ = &mut again => panic!("a merge was made of which no part landed"),
                    _ = tokio::time::sleep(std::time::Duration::from_millis(2)) => {}
                }
            }
            held.reached().await;
            assert_eq!(needed.load(Relaxed), 7 + more);
            drop(again);
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            assert_eq!(needed.load(Relaxed), 7 + more);
            held.let_go();
            let began = Instant::now();
            while needed.load(Relaxed) != 7 {
                assert!(began.elapsed() < crate::stops::ENDS_WITHIN, "{} counted with no thread held", needed.load(Relaxed));
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
            parted.shut_at.store(0, Relaxed);
            parted.open.send_replace(true);
            // What it was sending is given up; an index it was ending
            // when it was let go of is ended all the same, and is in the
            // store with no table that names it, for a look over the
            // store to find.
            assert_eq!(store.uploads_settled().await, None);
            let (data, indexes) = parted.ended();
            assert!(data.len() + indexes.len() >= 3 && data.iter().all(|&(_, _, finished)| !finished), "{data:?} {indexes:?}");
            assert_eq!(files().0, 0);
            for left in std::fs::read_dir(dir.join("index")).into_iter().flatten().flatten() {
                std::fs::remove_file(left.path()).unwrap();
            }
        }
        std::fs::remove_dir_all(&dir).ok();
    }

    /// What a merge holds of the parts of an upload is what it is counted
    /// to hold ([`Streaming::held_bytes`]): the part being filled, the one
    /// waiting, and those on their way. With a store that lets no part
    /// land, the writer fills that many and no more.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_upload_holds_the_parts_it_is_counted_to_hold() {
        use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
        let dir = std::env::temp_dir().join(format!("siglake-merge-held-{}", uuid::Uuid::now_v7().simple()));
        let spec: SinkSpec = format!("file://{}", dir.display()).parse().unwrap();
        let (store, parted) = Parted::over(&Store::open(&spec, "us-west-2").unwrap().unwrap());
        for uploads in [1usize, 2, 4] {
            parted.open.send_replace(false);
            let (part_bytes, all) = (1000usize, 12u64);
            let (to, parts) = mpsc::channel::<Bytes>(1);
            // The parts the writer has filled: handed on, or being handed.
            let filled = Arc::new(AtomicU64::new(0));
            let of_writer = filled.clone();
            let writer = std::thread::spawn(move || -> std::io::Result<()> {
                let mut sink = PartSink::new(part_bytes, to, Default::default());
                for _ in 0..all {
                    of_writer.fetch_add(1, Relaxed);
                    sink.write_all(&vec![7u8; part_bytes])?;
                }
                sink.finish()
            });
            let key = store.key(&format!("data/held-{uploads}.bin"));
            let held = async {
                // Until the writer can go no further, and a while more.
                let began = Instant::now();
                while filled.load(Relaxed) < uploads as u64 + 2 && began.elapsed() < std::time::Duration::from_secs(20) {
                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                }
                tokio::time::sleep(std::time::Duration::from_millis(300)).await;
                let held = filled.load(Relaxed);
                parted.open.send_replace(true);
                held
            };
            let (sent, held) = tokio::join!(put_parts(&store, &key, parts, part_bytes, uploads), held);
            assert_eq!(held, uploads as u64 + 2, "{uploads} parts at once");
            sent.unwrap().finish().await.unwrap();
            writer.join().unwrap().unwrap();
            assert_eq!(parted.ended().0, [(all, part_bytes, true)]);
        }
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A commit of one file of `rows` rows and `size` stored bytes whose
    /// rows are of the time `at`: what the plans by bytes are tried with.
    fn sized(name: &str, at: i64, rows: u64, size: u64) -> Commit {
        let manifest = ManifestRef { path: name.to_string(), length: 0, sequence_number: at, min_sequence_number: at, added_snapshot_id: 0, added_files: 0, existing_files: 0, deleted_files: 0, added_rows: 0, existing_rows: 0, deleted_rows: 0, days: None };
        (manifest, Arc::new(vec![LiveFile { path: format!("s3://b/t/data/f{at:05}.parquet"), rows, size, min_ts_ns: at, max_ts_ns: at, sorted: true, day: None, index: None }]))
    }

    /// The merges of a plan: the commits of each, the stored bytes each
    /// file it makes has sources of, whether it is of old files, and
    /// whether the bound on a merged file's bytes shaped it.
    fn shapes(tasks: &[Task]) -> Vec<(Vec<String>, Vec<u64>, bool, bool)> {
        tasks.iter().map(|task| (task.manifests.iter().map(|(m, _)| m.path.clone()).collect(), task.outputs.iter().map(|files| files.iter().map(|f| f.size).sum()).collect(), task.old, task.bound)).collect()
    }

    fn names(from: usize, to: usize) -> Vec<String> {
        (from..to).map(|n| format!("c{n:02}")).collect()
    }

    /// A merge behind ingest takes no more commits than have files of the
    /// bound's stored bytes between them: the group the policy gives it is
    /// cut short there, in the table's order, and what it is cut short by
    /// waits in commits of its own for the next plan. The file it makes
    /// is of half the bound or more, and is in no merge again.
    #[test]
    fn a_merge_stops_short_of_the_bound_on_a_merged_files_bytes() {
        let bounded = Policy { target_rows: 10_000, merge_factor: 10, max_merge_factor: 12, min_level_rows: 100, max_file_bytes: 100, ..Policy::default() };
        let commits: Vec<Commit> = (0..12).map(|n| sized(&format!("c{n:02}"), n, 100, 20)).collect();
        // Twelve commits of a hundred rows and twenty bytes: one merge of
        // them all by their rows, and of the first five by their bytes.
        assert_eq!(shapes(&plan(commits.clone(), &bounded, Waiting::Wait)), [(names(0, 5), vec![100], false, true)]);
        // At the bound exactly the group is whole, and a byte under it
        // one commit short. Either file is one the bound keeps as it is.
        assert_eq!(shapes(&plan(commits.clone(), &Policy { max_file_bytes: 240, ..bounded }, Waiting::Wait)), [(names(0, 12), vec![240], false, true)]);
        assert_eq!(shapes(&plan(commits.clone(), &Policy { max_file_bytes: 239, ..bounded }, Waiting::Wait)), [(names(0, 11), vec![220], false, true)]);
        // The file made is in the table in their place: half the bound or
        // more, it is in no merge, whatever is to wait. The seven left are
        // too few to be due, and of a table gone quiet the first five of
        // them are put together.
        let after: Vec<Commit> = [sized("made", 0, 500, 100)].into_iter().chain(commits[5..].iter().cloned()).collect();
        assert!(plan(after.clone(), &bounded, Waiting::Wait).is_empty());
        for what in [Waiting::Settle, Waiting::All] {
            assert_eq!(shapes(&plan(after.clone(), &bounded, what)), [(names(5, 10), vec![100], false, true)], "{what:?}");
        }
        // A commit that is past the bound by itself is in no merge, and
        // the plan goes on after it.
        let wide = |n: usize| -> Commit {
            let (manifest, files) = sized(&format!("c{n:02}"), n as i64, 100, 40);
            (manifest, Arc::new(vec![files[0].clone(), LiveFile { path: format!("s3://b/t/data/g{n:05}.parquet"), ..files[0].clone() }, LiveFile { path: format!("s3://b/t/data/h{n:05}.parquet"), ..files[0].clone() }]))
        };
        let with_wide: Vec<Commit> = [wide(0)].into_iter().chain(commits[1..].iter().cloned()).collect();
        assert_eq!(shapes(&plan(with_wide, &bounded, Waiting::Wait)), [(names(1, 6), vec![100], false, true)]);
        // A file made within the bound of fewer rows than make a file
        // large, and of half the bound's bytes or more: no merge takes it
        // again for its bytes, and the merge that makes it is said to be
        // one the bound shaped.
        assert_eq!(shapes(&plan(commits.clone(), &Policy { max_file_bytes: 480, ..bounded }, Waiting::Wait)), [(names(0, 12), vec![240], false, true)]);
        assert_eq!(shapes(&plan(commits, &Policy { max_file_bytes: 482, ..bounded }, Waiting::Wait)), [(names(0, 12), vec![240], false, false)]);
    }

    /// A file of half the bound's stored bytes or more is never a source
    /// again, whatever its rows and whatever is to wait: so nothing is
    /// copied for ever. It is what it is for good, and is told so.
    #[test]
    fn a_file_of_half_the_bound_or_more_is_never_a_source_again() {
        let bounded = Policy { target_rows: 10_000, merge_factor: 10, max_merge_factor: 12, min_level_rows: 100, max_file_bytes: 100, ..Policy::default() };
        let taken = |tasks: &[Task], name: &str| tasks.iter().any(|task| task.manifests.iter().any(|(m, _)| m.path == name));
        let told = |commits: &[Commit], policy: &Policy| -> Vec<String> { settled(commits.to_vec(), policy, newest_ns(commits), &HashSet::new()).into_iter().map(|m| m.path).collect() };
        // Twelve commits of a hundred rows, one of them of fifty bytes.
        let commits: Vec<Commit> = (0..12).map(|n| sized(&format!("c{n:02}"), n, 100, if n == 3 { 50 } else { 10 })).collect();
        for what in [Waiting::Wait, Waiting::Settle, Waiting::All] {
            let tasks = plan(commits.clone(), &bounded, what);
            assert!(!tasks.is_empty() && !taken(&tasks, "c03"), "{what:?}: {:?}", shapes(&tasks));
            assert!(shapes(&tasks).iter().all(|(_, bytes, _, _)| bytes.iter().all(|&bytes| bytes <= 100)), "{what:?}: {:?}", shapes(&tasks));
            // One byte fewer and it is a source as the others are; with no
            // bound it is as well.
            assert!(taken(&plan(commits.clone(), &Policy { max_file_bytes: 102, ..bounded }, what), "c03"), "{what:?}");
            assert!(taken(&plan(commits.clone(), &Policy { max_file_bytes: 0, ..bounded }, what), "c03"), "{what:?}");
        }
        assert_eq!((told(&commits, &bounded), told(&commits, &Policy { max_file_bytes: 0, ..bounded })), (vec!["c03".to_owned()], vec![]));
        assert!(bounded.small(&commits[2].1[0]) && !bounded.small(&commits[3].1[0]) && Policy { max_file_bytes: 0, ..bounded }.small(&commits[3].1[0]));
        // Among old files as well: of four that hold a merged file's rows,
        // the one of fifty bytes is left, and ends the run before it.
        let old = Policy { old_target_rows: 40_000, old_after_ns: 1000, ..bounded };
        let commits: Vec<Commit> = (0..4).map(|n| sized(&format!("c{n:02}"), n, 10_000, if n == 1 { 50 } else { 30 })).chain([sized("new", 9000, 40_000, 30)]).collect();
        for what in [Waiting::Wait, Waiting::Settle, Waiting::All] {
            assert!(!taken(&plan(commits.clone(), &old, what), "c01"), "{what:?}");
            assert_eq!(shapes(&plan(commits.clone(), &Policy { max_file_bytes: 0, ..old }, what)), [(names(0, 4), vec![140], true, false)], "{what:?}");
        }
        assert_eq!(shapes(&plan(commits.clone(), &old, Waiting::All)), [(names(2, 4), vec![60], true, false)]);
        assert!(told(&commits, &old).contains(&"c01".to_owned()));
    }

    /// A merge of old files takes no more commits than have files of the
    /// bound's stored bytes between them: its run ends before the commit
    /// that would take it past, and the next begins there.
    #[test]
    fn a_merge_of_old_files_stops_short_of_the_bound_on_a_merged_files_bytes() {
        let bounded = Policy { target_rows: 10_000, merge_factor: 10, max_merge_factor: 12, min_level_rows: 100, old_target_rows: 40_000, old_after_ns: 1000, fold_late: false, max_file_bytes: 100 };
        // Eight old files of ten thousand rows and thirty bytes, and a new
        // one: by their rows two merges of four, and by their bytes two of
        // three, with two left that wait for a third.
        let commits: Vec<Commit> = (0..8).map(|n| sized(&format!("c{n:02}"), n, 10_000, 30)).chain([sized("new", 9000, 40_000, 30)]).collect();
        let unbounded = Policy { max_file_bytes: 0, ..bounded };
        assert_eq!(shapes(&plan(commits.clone(), &unbounded, Waiting::Wait)), [(names(0, 4), vec![120], true, false), (names(4, 8), vec![120], true, false)]);
        assert_eq!(shapes(&plan(commits.clone(), &bounded, Waiting::Wait)), [(names(0, 3), vec![90], true, true), (names(3, 6), vec![90], true, true)]);
        assert_eq!(shapes(&plan(commits.clone(), &bounded, Waiting::All)), [(names(0, 3), vec![90], true, true), (names(3, 6), vec![90], true, true), (names(6, 8), vec![60], true, false)]);
        // At the bound exactly a run is whole.
        assert_eq!(shapes(&plan(commits.clone(), &Policy { max_file_bytes: 120, ..bounded }, Waiting::Wait)), [(names(0, 4), vec![120], true, false), (names(4, 8), vec![120], true, false)]);
        // A commit a merge is reading ends a run as it did.
        let busy: HashSet<String> = ["c02".to_string()].into();
        let tasks = plan_but(commits, &bounded, Waiting::Wait, 9000, i64::MIN, &busy);
        assert_eq!(shapes(&tasks), [(names(3, 6), vec![90], true, true)]);
    }

    #[derive(clap::Parser)]
    struct AskedToMerge {
        #[command(flatten)]
        merge: MergeArgs,
    }

    /// `siglake merge` bounds the stored bytes a merged file has sources
    /// of as `--max-file-gib` says: 128 GiB unless told, and none at 0.
    #[test]
    fn a_merge_command_bounds_a_merged_files_bytes_as_its_flag_says() {
        use clap::Parser;
        let policy = |flags: &[&str]| AskedToMerge::parse_from(["merge", "--table", "file:///nowhere"].iter().chain(flags).copied()).merge.policy();
        assert_eq!(policy(&[]).max_file_bytes, 128 << 30);
        assert_eq!(policy(&["--max-file-gib", "0.5"]).max_file_bytes, 1 << 29);
        assert_eq!(policy(&["--merge-max-file-gib", "2"]).max_file_bytes, 2 << 30);
        assert_eq!(policy(&["--max-file-gib", "0"]).max_file_bytes, 0);
    }

    /// A bound said in GiB is that many bytes: none at zero or where what
    /// is said is no number of bytes, and a byte where it comes to less.
    #[test]
    fn a_bound_said_in_gib_is_one_in_bytes() {
        assert_eq!([128.0, 0.5, 0.0, -1.0, f64::NAN, 1e-10, f64::MIN_POSITIVE].map(Policy::bytes_of_gib), [137_438_953_472, 536_870_912, 0, 0, 0, 1, 1]);
        assert_eq!(Policy::default().max_file_bytes, 0);
    }

    /// With no bound, and with the bound a server has unless told (128
    /// GiB), the plans of files of ordinary rows are the ones written out
    /// here: those the tests that were there before the bound hold of
    /// files of a byte each, and those of the inputs of the tests of the
    /// bound.
    #[test]
    fn with_no_bound_on_a_merged_files_bytes_the_plans_are_as_they_were() {
        let policy = Policy { target_rows: 10_000, merge_factor: 10, max_merge_factor: 12, min_level_rows: 100, ..Policy::default() };
        let default = Policy { max_file_bytes: Policy::bytes_of_gib(128.0), ..policy };
        // Ten commits of late rows and ten of the others, turn about: a
        // merge of each and no merge of both
        // (`late_commits_are_merged_with_late_commits_only`).
        let commit = |n: usize, late: bool| -> Commit {
            let (manifest, _) = sized(&format!("m{n}"), n as i64, 100, 1);
            let name = |k: usize| format!("s3://b/t/data/{}c{n}-{k}.parquet", if late { "late-" } else { "" });
            (manifest, Arc::new((0..4).map(|k| LiveFile { path: name(k), rows: 25, size: 1, min_ts_ns: n as i64, max_ts_ns: n as i64, sorted: true, day: None, index: None }).collect()))
        };
        let turn_about: Vec<Commit> = (0..20).map(|n| commit(n, n % 2 == 1)).collect();
        let bounds = [0, default.max_file_bytes];
        for max_file_bytes in bounds {
            let tasks = plan(turn_about.clone(), &Policy { max_file_bytes, ..policy }, Waiting::Wait);
            assert_eq!(tasks.iter().map(|task| (task.manifests.len(), task.outputs.len(), task.bound)).collect::<Vec<_>>(), [(10, 1, false), (10, 1, false)], "{max_file_bytes}");
        }
        // Old files, as `the_commits_no_merge_takes_again_are_told_and_a_gathered_manifest_is_left_alone`
        // has them: put together before, left beside, waiting for a fourth.
        let old = Policy { old_target_rows: 40_000, old_after_ns: 1000, ..policy };
        let rows = [40_000, 10_000, 40_000, 10_000, 10_000, 10_000];
        let olds: Vec<Commit> = rows.iter().enumerate().map(|(n, &rows)| sized(&format!("c{n:02}"), n as i64, rows, 1)).chain([sized("c06", 6000, 100, 1), sized("c07", 6001, 40_000, 1), sized("c08", 9000, 40_000, 1)]).collect();
        let told = |commits: &[Commit], policy: &Policy| -> Vec<String> { settled(commits.to_vec(), policy, newest_ns(commits), &HashSet::new()).into_iter().map(|m| m.path).collect() };
        for max_file_bytes in bounds {
            assert_eq!(told(&olds, &Policy { max_file_bytes, ..old }), ["c00", "c01", "c02", "c03", "c04", "c05", "c07", "c08"], "{max_file_bytes}");
        }
        // And the inputs of the tests of the bound.
        let fresh: Vec<Commit> = (0..12).map(|n| sized(&format!("c{n:02}"), n, 100, 20)).collect();
        let aged: Vec<Commit> = (0..8).map(|n| sized(&format!("c{n:02}"), n, 10_000, 30)).chain([sized("new", 9000, 40_000, 30)]).collect();
        for max_file_bytes in bounds {
            assert_eq!(shapes(&plan(fresh.clone(), &Policy { max_file_bytes, ..policy }, Waiting::Wait)), [(names(0, 12), vec![240], false, false)], "{max_file_bytes}");
            assert_eq!(shapes(&plan(aged.clone(), &Policy { max_file_bytes, ..old }, Waiting::Wait)), [(names(0, 4), vec![120], true, false), (names(4, 8), vec![120], true, false)], "{max_file_bytes}");
        }
    }

    /// Planned again and again, each plan's merges made before the next,
    /// a table at rest with a bound on a merged file's bytes comes to an
    /// end. Every plan on the way puts files together and none past the
    /// bound; at the end every commit is told settled but one of a single
    /// file at the most, which waits for rows to be put with as it does
    /// where there is no bound. So no commit is passed over at every plan:
    /// not one of a single file ahead of a commit that takes the run past
    /// the bound, and not what stands on either side of a commit that is
    /// past the bound by itself, which is in no merge and is told settled.
    #[test]
    fn planned_again_and_again_every_commit_is_merged_or_told_settled() {
        const BOUND: u64 = 1000;
        let policy = Policy { target_rows: 1_000_000, merge_factor: 10, max_merge_factor: 12, min_level_rows: 100, max_file_bytes: BOUND, ..Policy::default() };
        let file = |name: String, rows: u64, size: u64, at: (i64, i64)| LiveFile { path: format!("s3://b/t/data/{name}.parquet"), rows, size, min_ts_ns: at.0, max_ts_ns: at.1, sorted: true, day: None, index: None };
        let commit = |name: &str, at: i64, sizes: &[u64]| -> Commit { (sized(name, at, 1, 1).0, Arc::new(sizes.iter().enumerate().map(|(k, &size)| file(format!("{name}-{k}"), 1, size, (at, at))).collect())) };
        let files_of = |commits: &[Commit]| commits.iter().map(|(_, files)| files.len()).sum::<usize>();
        let bytes_of = |commits: &[Commit]| commits.iter().flat_map(|(_, files)| files.iter()).map(|file| file.size).sum::<u64>();
        // The table once every merge of a plan is made: the commits of
        // each merge gone, and one commit of the files it made where the
        // first of them was.
        let merged = |commits: Vec<Commit>, tasks: &[Task], round: usize| -> Vec<Commit> {
            let mut next = commits;
            for (n, task) in tasks.iter().enumerate() {
                let taken: HashSet<&str> = task.manifests.iter().map(|(manifest, _)| manifest.path.as_str()).collect();
                let at = next.iter().take_while(|(manifest, _)| !taken.contains(manifest.path.as_str())).count();
                let sequence = next[at].0.sequence_number;
                let made: Vec<LiveFile> = task
                    .outputs
                    .iter()
                    .enumerate()
                    .map(|(k, sources)| {
                        let size: u64 = sources.iter().map(|source| source.size).sum();
                        assert!(sources.len() > 1 && size <= BOUND, "a merged file of {} files and {size} bytes", sources.len());
                        let at = (sources.iter().map(|source| source.min_ts_ns).min().unwrap(), sources.iter().map(|source| source.max_ts_ns).max().unwrap());
                        file(format!("m-{:032x}", (round * 1_000_000 + n * 1000 + k) as u128), sources.iter().map(|source| source.rows).sum(), size, at)
                    })
                    .collect();
                next.retain(|(manifest, _)| !taken.contains(manifest.path.as_str()));
                next.insert(at, (sized(&format!("r{round}-{n}"), sequence, 1, 1).0, Arc::new(made)));
            }
            next
        };
        // Each round of merges has a number of its own, whichever plans
        // it is of: what it makes is named by it.
        let rounds = std::cell::Cell::new(0usize);
        let at_rest = |mut commits: Vec<Commit>, what: Waiting| -> Vec<Commit> {
            let (files, bytes) = (files_of(&commits), bytes_of(&commits));
            for round in 0.. {
                let tasks = plan(commits.clone(), &policy, what);
                if tasks.is_empty() {
                    break;
                }
                assert!(round < files, "the plans do not come to an end");
                let before = files_of(&commits);
                commits = merged(commits, &tasks, rounds.replace(rounds.get() + 1));
                assert!(files_of(&commits) < before && bytes_of(&commits) == bytes, "{what:?}: {} files of {before}, {} bytes of {bytes}", files_of(&commits), bytes_of(&commits));
            }
            commits
        };
        let check = |began: Vec<Commit>| {
            let commits = at_rest(began.clone(), Waiting::All);
            let waits: Vec<usize> = commits.iter().filter(|(_, files)| policy.waits(files)).map(|(_, files)| files.len()).collect();
            assert!(waits.len() <= 1 && waits.iter().all(|&files| files == 1), "{waits:?} wait of {:?}", began.iter().map(|(_, files)| files.iter().map(|file| file.size).collect::<Vec<_>>()).collect::<Vec<_>>());
            let told: HashSet<String> = settled(commits.clone(), &policy, newest_ns(&commits), &HashSet::new()).into_iter().map(|manifest| manifest.path).collect();
            assert!(commits.iter().all(|(manifest, files)| policy.waits(files) != told.contains(&manifest.path)));
            commits
        };
        // A server plans otherwise than the command: while rows arrive
        // its small commits wait for more like them, and once the table is
        // quiet what waits is put together as a quiet table's is. Planned
        // so again and again, one way and then the other, the plans come
        // to an end, no merged file is past the bound (`at_rest` and
        // `merged` hold them to both), and what waits at the end is told
        // from what is settled as the command's plans leave it.
        let served = |began: Vec<Commit>| {
            let mut commits = began;
            loop {
                let before = files_of(&commits);
                commits = at_rest(at_rest(commits, Waiting::Wait), Waiting::Settle);
                if files_of(&commits) == before {
                    break;
                }
            }
            let told: HashSet<String> = settled(commits.clone(), &policy, newest_ns(&commits), &HashSet::new()).into_iter().map(|manifest| manifest.path).collect();
            assert!(commits.iter().all(|(manifest, files)| policy.waits(files) != told.contains(&manifest.path)));
            commits.iter().filter(|(_, files)| policy.waits(files)).map(|(_, files)| files.len()).collect::<Vec<usize>>()
        };
        let sizes = |commits: &[Commit]| -> Vec<Vec<u64>> { commits.iter().map(|(_, files)| files.iter().map(|file| file.size).collect()).collect() };
        // One file ahead of a commit of two that takes the run past the
        // bound: the two are put together, the one waits, and a commit
        // that comes after is put with it.
        assert_eq!(sizes(&check(vec![commit("c0", 0, &[300]), commit("c1", 1, &[400, 400])])), [vec![300], vec![800]]);
        assert_eq!(sizes(&check(vec![commit("c0", 0, &[300]), commit("c1", 1, &[400, 400]), commit("c2", 2, &[450, 450]), commit("c3", 3, &[200])])), [vec![500], vec![800], vec![900]]);
        // A commit past the bound by itself is in no merge, and what is
        // on either side of it is put together.
        assert_eq!(sizes(&check(vec![commit("c0", 0, &[300]), commit("c1", 1, &[400, 400, 400]), commit("c2", 2, &[300])])), [vec![600], vec![400, 400, 400]]);
        // And tables of any commits: one to twelve of them, of one to four
        // files each, of a byte to just under half the bound.
        let mut drawn = 0x2545_f491_4f6c_dd1du64;
        let mut draw = |most: u64| {
            drawn ^= drawn << 13;
            drawn ^= drawn >> 7;
            drawn ^= drawn << 17;
            1 + drawn % most
        };
        for table in 0..500 {
            let commits: Vec<Commit> = (0..draw(12))
                .map(|n| {
                    let sizes: Vec<u64> = (0..draw(4)).map(|_| if draw(3) == 1 { draw(40) } else { 250 + draw(249) }).collect();
                    commit(&format!("t{table}c{n:02}"), n as i64, &sizes)
                })
                .collect();
            check(commits.clone());
            let began: Vec<Vec<u64>> = sizes(&commits);
            let waits = served(commits);
            assert!(waits.iter().all(|&files| files == 1), "a server's plans leave commits of {waits:?} files waiting, of {began:?}");
        }
    }

    /// In a table: the merges of old files stop short of the bound, the
    /// files they make are left as they are, and the server counts the
    /// merges the bound shaped.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_merges_a_bound_on_bytes_shaped_are_counted() {
        use crate::merger::{MergeConfig, Merger};
        use std::sync::atomic::Ordering::Relaxed;
        let dir = std::env::temp_dir().join(format!("siglake-merge-bound-{}", uuid::Uuid::now_v7().simple()));
        let spec: SinkSpec = format!("file://{}", dir.display()).parse().unwrap();
        let store = Store::open(&spec, "us-west-2").unwrap().unwrap();
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        // Eight commits of one file of four thousand rows.
        let mut largest = 0u64;
        for commit in 0..8usize {
            let source = source(&batch(commit * 10_000, 4000), "time-buckets,group-counts,seg3");
            let name = format!("ab-00-{commit:06}");
            let (data, index) = (format!("data/{name}.parquet"), format!("index/{name}.puffin"));
            store.store.put(&store.key(&data), source.data.clone().into()).await.unwrap();
            let sidecar = source.index.clone().unwrap();
            store.store.put(&store.key(&index), sidecar.clone().into()).await.unwrap();
            largest = largest.max(source.data.len() as u64);
            let file = DataFile {
                path: store.url_for(&data),
                size: source.data.len() as u64,
                rows: source.file.rows,
                min_ts_ns: source.file.min_ts_ns,
                max_ts_ns: source.file.max_ts_ns,
                sorted: true,
                day: None,
                stats: None,
                index: Some(IndexFile { path: store.url_for(&index), size: sidecar.len() as u64, tail: crate::index::index_tail(&sidecar) }),
                index_blob: None,
            };
            table.append(&[file], None).await.unwrap();
        }
        // By their rows the old files go four to a merge. The bound is
        // what three of them come to and less than four do.
        let bound = 3 * largest + largest / 2;
        let policy = Policy { target_rows: 4000, merge_factor: 2, max_merge_factor: 12, min_level_rows: 100, old_target_rows: 16_000, old_after_ns: -1, fold_late: false, max_file_bytes: bound };
        let cfg = MergeConfig { policy, jobs: 1, old_jobs: 1, fetches: 4, keep_bytes: 0, left_after: None, quiet: None, runtime: tokio::runtime::Handle::current(), fold: None };
        let metrics = Arc::new(crate::metrics::Metrics::default());
        let mut merger = Merger::new(cfg, store.clone(), Shape::Otel, false, metrics.clone(), None);
        for _ in 0..6 {
            merger.plan(&mut table).await;
            merger.drain_all(&mut table).await;
        }
        let mut files: Vec<(u64, u64)> = table.list_files().await.unwrap().iter().flat_map(|files| files.iter().map(|f| (f.rows, f.size))).collect();
        files.sort();
        assert_eq!(files.iter().map(|&(rows, _)| rows).collect::<Vec<_>>(), [4000, 4000, 12_000, 12_000]);
        assert!(files.iter().all(|&(_, size)| size <= bound) && files[2..].iter().all(|&(_, size)| size >= bound / 2), "{files:?} within {bound}");
        assert_eq!((metrics.old_merges.load(Relaxed), metrics.merges_bound_by_bytes.load(Relaxed), metrics.merge_failures.load(Relaxed)), (2, 2, 0));
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A merge that fails waits by itself. Its sources are not tried again
    /// before a wait that is longer each time it fails, the table's other
    /// merges go on meanwhile, and the server says that one waits. When it
    /// goes through nothing is remembered of it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_merge_that_fails_waits_by_itself_and_the_others_go_on() {
        use crate::merger::{MergeConfig, Merger};
        use std::sync::atomic::Ordering::Relaxed;
        let dir = std::env::temp_dir().join(format!("siglake-merge-waits-{}", uuid::Uuid::now_v7().simple()));
        let spec: SinkSpec = format!("file://{}", dir.display()).parse().unwrap();
        let store = Store::open(&spec, "us-west-2").unwrap().unwrap();
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        // Eight commits of one file of four thousand rows: old files, of
        // which two merges of old files make two, one merge at a time.
        for commit in 0..8usize {
            let source = source(&batch(commit * 10_000, 4000), "time-buckets,group-counts,seg3");
            let name = format!("ab-00-{commit:06}");
            let (data, index) = (format!("data/{name}.parquet"), format!("index/{name}.puffin"));
            store.store.put(&store.key(&data), source.data.clone().into()).await.unwrap();
            let sidecar = source.index.clone().unwrap();
            store.store.put(&store.key(&index), sidecar.clone().into()).await.unwrap();
            let file = DataFile {
                path: store.url_for(&data),
                size: source.data.len() as u64,
                rows: source.file.rows,
                min_ts_ns: source.file.min_ts_ns,
                max_ts_ns: source.file.max_ts_ns,
                sorted: true,
                day: None,
                stats: None,
                index: Some(IndexFile { path: store.url_for(&index), size: sidecar.len() as u64, tail: crate::index::index_tail(&sidecar) }),
                index_blob: None,
            };
            table.append(&[file], None).await.unwrap();
        }
        let policy = Policy { target_rows: 4000, merge_factor: 2, max_merge_factor: 12, min_level_rows: 100, old_target_rows: 16_000, old_after_ns: -1, fold_late: false, max_file_bytes: 0 };
        let cfg = MergeConfig { policy, jobs: 1, old_jobs: 1, fetches: 4, keep_bytes: 0, left_after: None, quiet: None, runtime: tokio::runtime::Handle::current(), fold: None };
        let metrics = Arc::new(crate::metrics::Metrics::default());
        let mut merger = Merger::new(cfg, store.clone(), Shape::Otel, false, metrics.clone(), None);
        let count = |counter: &std::sync::atomic::AtomicU64| counter.load(Relaxed);
        // A file of the first merge is not in the store: that merge cannot
        // go through, however often it is made.
        let gone = dir.join("data/ab-00-000001.parquet");
        let bytes = std::fs::read(&gone).unwrap();
        std::fs::remove_file(&gone).unwrap();
        merger.plan(&mut table).await;
        assert_eq!(count(&metrics.old_merges_in_flight), 1);
        merger.drain_all(&mut table).await;
        assert_eq!((count(&metrics.merge_failures), count(&metrics.old_merges), merger.failing()), (1, 0, vec![(1, 1)]));
        // The second merge is made while the first fails and waits: with
        // the one place there is, it is never made by a server that takes
        // the first again whenever it may take anything.
        let began = Instant::now();
        while count(&metrics.old_merges) == 0 {
            assert!(began.elapsed() < std::time::Duration::from_secs(300), "the table's other merge was not made: {} failures", count(&metrics.merge_failures));
            merger.plan(&mut table).await;
            merger.drain_all(&mut table).await;
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
        let rows = |files: Vec<Arc<Vec<LiveFile>>>| files.iter().flat_map(|files| files.iter().map(|f| f.rows)).collect::<Vec<u64>>();
        assert_eq!(rows(table.list_files().await.unwrap()).iter().filter(|&&rows| rows == 16_000).count(), 1);
        // The first is made again after each wait, and each wait is twice
        // the last: after six failures it is 640 ms here, where the first
        // was 20. While it waits nothing of it begins, the server says
        // that one merge waits, and a table gone quiet is not yet at rest.
        while count(&metrics.merge_failures) < 6 {
            assert!(began.elapsed() < std::time::Duration::from_secs(300), "{} failures", count(&metrics.merge_failures));
            tokio::time::sleep(merger.waits()).await;
            merger.plan(&mut table).await;
            merger.drain_all(&mut table).await;
        }
        assert_eq!((count(&metrics.merge_failures), merger.failing()), (6, vec![(6, 6)]));
        // What is asked of the wait is asked only where it was not over
        // when the asking was done, however long this machine took.
        let (wait, read) = (merger.waits(), Instant::now());
        assert!(wait <= std::time::Duration::from_millis(640), "{wait:?}");
        merger.plan(&mut table).await;
        let (idle, quiet, waiting) = (merger.idle(), merger.plan_quiet(&mut table).await, count(&metrics.merges_waiting_after_failure));
        if read.elapsed() < wait {
            assert!(idle, "a merge that had failed was made again before its wait was over");
            assert_eq!((quiet, waiting), (None, 1));
        }
        assert_eq!((count(&metrics.merge_failures), count(&metrics.old_merges)), (6, 1));
        // Its file is there again: after the wait the merge goes through,
        // and nothing waits or is remembered.
        std::fs::write(&gone, &bytes).unwrap();
        tokio::time::sleep(merger.waits()).await;
        merger.plan(&mut table).await;
        assert_eq!((count(&metrics.old_merges_in_flight), count(&metrics.merges_waiting_after_failure)), (1, 0));
        merger.drain_all(&mut table).await;
        assert_eq!((count(&metrics.old_merges), count(&metrics.merge_failures), count(&metrics.merges_waiting_after_failure)), (2, 6, 0));
        assert_eq!((merger.failing(), merger.waits()), (vec![], std::time::Duration::ZERO));
        assert_eq!(rows(table.list_files().await.unwrap()), [16_000, 16_000]);
        assert_eq!(merger.plan_quiet(&mut table).await, Some(false));
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A merge whose files the table does not take, for a commit of it
    /// that another writer took out meanwhile, has failed, and is not made
    /// again as it was: the log says that of it, and not that it is tried
    /// again. What the table no longer names is forgotten at the next
    /// plan; so is what is left of a merge once its wait is over and no
    /// plan makes a merge of it: nothing waits then and nothing is owed.
    /// The server says how many merges wait after each failure, of a merge
    /// by itself and of what merges made going into the table, and says
    /// none once the table's merger is gone.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_merge_a_commit_of_which_another_writer_took_is_not_made_again_as_it_was() {
        use crate::merger::{MergeConfig, Merger};
        use std::sync::atomic::Ordering::Relaxed;
        // A commit of one file of four thousand rows, in the store or not.
        async fn commit(store: &Store, table: &mut Table, commit: usize, stored: bool) {
            let source = source(&batch(commit * 10_000, 4000), "time-buckets,group-counts,seg3");
            let name = format!("ab-00-{commit:06}");
            let (data, index) = (format!("data/{name}.parquet"), format!("index/{name}.puffin"));
            let sidecar = source.index.clone().unwrap();
            if stored {
                store.store.put(&store.key(&data), source.data.clone().into()).await.unwrap();
                store.store.put(&store.key(&index), sidecar.clone().into()).await.unwrap();
            }
            let file = DataFile {
                path: store.url_for(&data),
                size: source.data.len() as u64,
                rows: source.file.rows,
                min_ts_ns: source.file.min_ts_ns,
                max_ts_ns: source.file.max_ts_ns,
                sorted: true,
                day: None,
                stats: None,
                index: Some(IndexFile { path: store.url_for(&index), size: sidecar.len() as u64, tail: crate::index::index_tail(&sidecar) }),
                index_blob: None,
            };
            table.append(&[file], None).await.unwrap();
        }
        // Another writer takes out of the table every commit but the one
        // of the file named: how many.
        async fn take(other: &mut Table, but: &str) -> usize {
            other.refresh().await.unwrap();
            let listed = other.list_files().await.unwrap();
            let taken: Vec<(ManifestRef, Vec<LiveFile>)> =
                other.manifests().iter().cloned().zip(listed.iter().map(|files| files.to_vec())).filter(|(_, files)| !files.iter().any(|file| file.path.ends_with(but))).collect();
            other.drop_files(&taken).await.unwrap();
            taken.len()
        }
        // The merges under way end, and what they made is put to the table.
        async fn ended(merger: &mut Merger, table: &mut Table) {
            let began = Instant::now();
            while !merger.idle() {
                assert!(began.elapsed() < std::time::Duration::from_secs(30), "a merge did not end");
                merger.settle(table, None).await;
                tokio::time::sleep(std::time::Duration::from_millis(2)).await;
            }
        }
        let dir = std::env::temp_dir().join(format!("siglake-merge-taken-{}", uuid::Uuid::now_v7().simple()));
        let spec: SinkSpec = format!("file://{}", dir.display()).parse().unwrap();
        let store = Store::open(&spec, "us-west-2").unwrap().unwrap();
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        let mut other = Table::open(store.clone(), TableOptions::default()).await.unwrap().unwrap();
        let policy = Policy { target_rows: 4000, merge_factor: 2, max_merge_factor: 12, min_level_rows: 100, old_target_rows: 16_000, old_after_ns: -1, fold_late: false, max_file_bytes: 0 };
        let cfg = MergeConfig { policy, jobs: 1, old_jobs: 1, fetches: 4, keep_bytes: 0, left_after: None, quiet: None, runtime: tokio::runtime::Handle::current(), fold: None };
        let metrics = Arc::new(crate::metrics::Metrics::default());
        let mut merger = Merger::new(cfg, store.clone(), Shape::Otel, false, metrics.clone(), None);
        let count = |counter: &std::sync::atomic::AtomicU64| counter.load(Relaxed);
        let owed = |merger: &Merger| merger.owed().iter().map(|owed| owed.said()["commits"].as_u64().unwrap()).collect::<Vec<u64>>();

        // Four commits, of which one merge of old files makes one file.
        // While it is made three of them go to another writer: the table
        // does not take the file, the merge has failed, and one waits.
        for n in 0..4 {
            commit(&store, &mut table, n, true).await;
        }
        merger.plan(&mut table).await;
        assert_eq!(count(&metrics.old_merges_in_flight), 1);
        assert_eq!(take(&mut other, "ab-00-000000.parquet").await, 3);
        ended(&mut merger, &mut table).await;
        assert_eq!((count(&metrics.merge_failures), count(&metrics.old_merges), merger.failing(), owed(&merger)), (1, 0, vec![(1, 1)], vec![4]));
        // One waits, as the server says: asked wherever the wait is not
        // over by now, however long this machine took to ask.
        assert!(count(&metrics.merges_waiting_after_failure) == 1 || merger.waits().is_zero());
        assert!(merger.told.len() == 1 && merger.told[0].contains("another writer has taken a commit of it") && !merger.told[0].contains("tried again"), "{:?}", merger.told);
        // Its wait over, no plan makes a merge of the one commit left:
        // nothing waits, and nothing is owed.
        tokio::time::sleep(merger.waits() + std::time::Duration::from_millis(5)).await;
        merger.plan(&mut table).await;
        assert!(merger.idle(), "one commit was made a merge of");
        assert_eq!((merger.failing(), owed(&merger), count(&metrics.merges_waiting_after_failure)), (vec![], vec![], 0));

        // Four commits more, and a merge of them with the one that was
        // left. Every commit of the table goes to another writer: at the
        // next plan, the merge's wait not over, the table names none of
        // its commits and nothing is remembered of it.
        for n in 4..8 {
            commit(&store, &mut table, n, true).await;
        }
        merger.plan(&mut table).await;
        assert_eq!(count(&metrics.old_merges_in_flight), 1);
        assert_eq!(take(&mut other, "no such file").await, 5);
        ended(&mut merger, &mut table).await;
        assert_eq!((count(&metrics.merge_failures), merger.failing()), (2, vec![(1, 1)]));
        assert!(count(&metrics.merges_waiting_after_failure) == 1 || merger.waits().is_zero());
        assert!(merger.told.len() == 2 && merger.told[1].contains("another writer has taken a commit of it"), "{:?}", merger.told);
        merger.plan(&mut table).await;
        assert_eq!((merger.failing(), merger.waits()), (vec![], std::time::Duration::ZERO));
        assert_eq!(merger.plan_quiet(&mut table).await, Some(false));

        // A merge that fails by itself, of files that are not in the
        // store, is tried again, and one waits. With the table's merger
        // gone none is said to.
        for n in 8..12 {
            commit(&store, &mut table, n, false).await;
        }
        merger.plan(&mut table).await;
        ended(&mut merger, &mut table).await;
        assert_eq!((count(&metrics.merge_failures), merger.failing()), (3, vec![(1, 1)]));
        assert!(count(&metrics.merges_waiting_after_failure) == 1 || merger.waits().is_zero());
        assert!(merger.told.len() == 3 && merger.told[2].contains("failed, for the first time, and is tried again in"), "{:?}", merger.told);
        drop(merger);
        assert_eq!(count(&metrics.merges_waiting_after_failure), 0);
        std::fs::remove_dir_all(&dir).ok();

        // Two merges under way at once, of four commits each, and what
        // both made put to the table in one change. Another writer has
        // taken a commit of each by then: each is told that it lost a
        // commit, and neither that it is tried again, whichever of the
        // two commits the table missed first.
        let dir = std::env::temp_dir().join(format!("siglake-merge-taken-two-{}", uuid::Uuid::now_v7().simple()));
        let spec: SinkSpec = format!("file://{}", dir.display()).parse().unwrap();
        let store = Store::open(&spec, "us-west-2").unwrap().unwrap();
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        let mut other = Table::open(store.clone(), TableOptions::default()).await.unwrap().unwrap();
        for n in 0..8 {
            commit(&store, &mut table, n, true).await;
        }
        let cfg = MergeConfig { policy, jobs: 1, old_jobs: 2, fetches: 4, keep_bytes: 0, left_after: None, quiet: None, runtime: tokio::runtime::Handle::current(), fold: None };
        let metrics = Arc::new(crate::metrics::Metrics::default());
        let mut merger = Merger::new(cfg, store.clone(), Shape::Otel, false, metrics.clone(), None);
        // As a compactor has them: as many merges of old files at once as
        // it is told, whatever the processors are doing. And as one that
        // keeps the table, which alone plans it and owes what fails.
        merger.take(crate::merger::Scope::All, 1 << 40);
        merger.keeps(true);
        merger.plan(&mut table).await;
        assert_eq!(count(&metrics.old_merges_in_flight), 2);
        other.refresh().await.unwrap();
        let listed = other.list_files().await.unwrap();
        let of_each = |file: &LiveFile| file.path.ends_with("ab-00-000001.parquet") || file.path.ends_with("ab-00-000005.parquet");
        let taken: Vec<(ManifestRef, Vec<LiveFile>)> = other.manifests().iter().cloned().zip(listed.iter().map(|files| files.to_vec())).filter(|(_, files)| files.iter().any(of_each)).collect();
        assert_eq!(taken.len(), 2);
        other.drop_files(&taken).await.unwrap();
        // Both have ended before either is put to the table.
        let began = Instant::now();
        while merger.finished().len() < 2 {
            assert!(began.elapsed() < std::time::Duration::from_secs(120), "the two merges did not end");
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
        merger.settle(&mut table, None).await;
        assert!(merger.idle());
        assert_eq!((count(&metrics.merge_failures), count(&metrics.old_merges), merger.failing()), (2, 0, vec![(1, 1), (1, 1)]));
        assert!(merger.told.len() == 2 && merger.told.iter().all(|said| said.contains("another writer has taken a commit of it") && !said.contains("tried again")), "{:?}", merger.told);
        std::fs::remove_dir_all(&dir).ok();
    }

    /// Work on old files that is under way when its table is closed is
    /// ended where it is, and what it was sending is given up in the
    /// store: no upload is left there with parts and no end. Nothing has
    /// failed, and the table is as it was.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_merge_of_old_files_ended_with_its_table_gives_up_what_it_was_sending() {
        use crate::merger::{MergeConfig, Merger};
        use std::sync::atomic::Ordering::Relaxed;
        let dir = std::env::temp_dir().join(format!("siglake-merge-ended-{}", uuid::Uuid::now_v7().simple()));
        let spec: SinkSpec = format!("file://{}", dir.display()).parse().unwrap();
        let (store, parted) = Parted::over(&Store::open(&spec, "us-west-2").unwrap().unwrap());
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        // Four commits of one file of four thousand rows: old files, of
        // which a merge of old files makes one.
        for commit in 0..4usize {
            let source = source(&batch(commit * 10_000, 4000), "time-buckets,group-counts,seg3");
            let name = format!("ab-00-{commit:06}");
            let (data, index) = (format!("data/{name}.parquet"), format!("index/{name}.puffin"));
            store.store.put(&store.key(&data), source.data.clone().into()).await.unwrap();
            let sidecar = source.index.clone().unwrap();
            store.store.put(&store.key(&index), sidecar.clone().into()).await.unwrap();
            let file = DataFile {
                path: store.url_for(&data),
                size: source.data.len() as u64,
                rows: source.file.rows,
                min_ts_ns: source.file.min_ts_ns,
                max_ts_ns: source.file.max_ts_ns,
                sorted: true,
                day: None,
                stats: None,
                index: Some(IndexFile { path: store.url_for(&index), size: sidecar.len() as u64, tail: crate::index::index_tail(&sidecar) }),
                index_blob: None,
            };
            table.append(&[file], None).await.unwrap();
        }
        let policy = Policy { target_rows: 4000, merge_factor: 2, max_merge_factor: 12, min_level_rows: 100, old_target_rows: 16_000, old_after_ns: -1, fold_late: false, max_file_bytes: 0 };
        let cfg = MergeConfig { policy, jobs: 1, old_jobs: 1, fetches: 4, keep_bytes: 0, left_after: None, quiet: None, runtime: tokio::runtime::Handle::current(), fold: None };
        let metrics = Arc::new(crate::metrics::Metrics::default());
        let mut merger = Merger::new(cfg, store.clone(), Shape::Otel, false, metrics.clone(), None);
        // No part lands: the merge stays at its sending, the file's upload
        // and the index's both begun, and the index's, which is ended
        // first, given its part.
        parted.open.send_replace(false);
        merger.plan(&mut table).await;
        assert_eq!((metrics.old_merges_in_flight.load(Relaxed), metrics.merges_in_flight.load(Relaxed)), (1, 0));
        let began = Instant::now();
        while parted.begun.load(Relaxed) < 2 || parted.given.load(Relaxed) < 1 {
            assert!(began.elapsed() < std::time::Duration::from_secs(300), "the merge sent nothing");
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        assert_eq!((parted.begun.load(Relaxed), parted.ended()), (2, (vec![], vec![])));
        // The merge's task has what the merges of old files are counted
        // to need together, which is this one's need: a merge made again
        // in larger parts adds there what more it holds.
        let needed = parted.needed.lock().unwrap().clone();
        assert!(matches!(needed.as_slice(), [Some(file), Some(index)] if file == index && *file >= Streaming::default().held_bytes()), "{needed:?}");
        // The table is closed. The merge is not waited for, as it never
        // was, and is ended where it is. The store answers again a moment
        // later: by then nothing is left of the merge to take an answer
        // but what ends or gives up its uploads.
        let open = parted.open.clone();
        let answers = tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            open.send_replace(true);
        });
        merger.drain(&mut table).await;
        assert!(!merger.idle());
        // The close is over once that is done, a moment after the store
        // answers: inside what it may wait for either, so that the work
        // has ended and nothing is said to be left.
        merger.close(&mut table).await;
        assert!(merger.idle() && merger.told.is_empty(), "{:?}", merger.told);
        // Every upload begun has ended or been given up, and had when the
        // close was over: the file's, which the merge held when it was let
        // go of, was given up, and the index's, which was being ended, was
        // ended by itself.
        let (files, indexes) = parted.ended();
        answers.await.unwrap();
        assert!(merger.idle());
        assert_eq!((metrics.old_merges_in_flight.load(Relaxed), metrics.old_merges.load(Relaxed), metrics.merge_failures.load(Relaxed)), (0, 0, 0));
        assert_eq!((files.len(), indexes.len()), (1, 1), "{files:?} {indexes:?}");
        assert!(!files[0].2 && indexes[0].2, "{files:?} {indexes:?}");
        let rows: Vec<u64> = table.list_files().await.unwrap().iter().flat_map(|files| files.iter().map(|f| f.rows)).collect();
        assert_eq!(rows, [4000; 4]);
        // And the merger is as good as before: the same merge, asked for
        // again, is made.
        merger.plan(&mut table).await;
        merger.drain_all(&mut table).await;
        assert_eq!((metrics.old_merges.load(Relaxed), metrics.merge_failures.load(Relaxed)), (1, 0));
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A table of four commits of one file of a thousand rows each, all of
    /// days long past to a merger that takes every file for old, in a store
    /// kept in memory, and what a merger of its needs.
    async fn four_old_files(name: &str) -> (Store, Arc<crate::stops::Watched>, Table, crate::merger::MergeConfig) {
        let store = Store { store: Arc::new(object_store::memory::InMemory::new()), prefix: name.to_string(), url: format!("memory:///{name}"), pointer: None, again: None };
        let (store, watched) = crate::stops::Watched::over(&store);
        let (table, cfg) = old_files(&store, 1).await;
        (store, watched, table, cfg)
    }

    /// The same of `merges` times four commits in `store`, of which each four
    /// are a merge, and a merger that makes all of them at once.
    pub(crate) async fn old_files(store: &Store, merges: usize) -> (Table, crate::merger::MergeConfig) {
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        for commit in 0..4 * merges {
            let source = source(&batch(commit * 10_000, 1000), "time-buckets,group-counts,seg3");
            let (data, index) = (format!("data/ab-00-{commit:06}.parquet"), format!("index/ab-00-{commit:06}.puffin"));
            store.store.put(&store.key(&data), source.data.clone().into()).await.unwrap();
            let sidecar = source.index.clone().unwrap();
            store.store.put(&store.key(&index), sidecar.clone().into()).await.unwrap();
            let index = IndexFile { path: store.url_for(&index), size: sidecar.len() as u64, tail: crate::index::index_tail(&sidecar) };
            let file = DataFile { path: store.url_for(&data), size: source.data.len() as u64, rows: 1000, min_ts_ns: source.file.min_ts_ns, max_ts_ns: source.file.max_ts_ns, sorted: true, day: None, stats: None, index: Some(index), index_blob: None };
            table.append(&[file], None).await.unwrap();
        }
        let policy = Policy { target_rows: 1000, merge_factor: 2, max_merge_factor: 12, min_level_rows: 100, old_target_rows: 4000, old_after_ns: -1, fold_late: false, max_file_bytes: 0 };
        (table, crate::merger::MergeConfig { policy, jobs: 1, old_jobs: merges, fetches: 4, keep_bytes: 0, left_after: None, quiet: None, runtime: tokio::runtime::Handle::current(), fold: None })
    }

    /// Another writer of the table puts the rows of these of its files, each
    /// alone in its commit, in files of its own, in one change: so each of
    /// those commits is gone from the table, and no row is.
    pub(crate) async fn written_again_by_another(store: &Store, files: &[&str]) {
        let mut other = Table::open(store.clone(), TableOptions::default()).await.unwrap().unwrap();
        let listed = other.list_files().await.unwrap();
        let of = |name: &str| other.manifests().iter().zip(&listed).find(|(_, files)| files.iter().any(|file| file.path.ends_with(name))).map(|(manifest, files)| (manifest.clone(), files.to_vec())).expect("the file's commit");
        let taken: Vec<(ManifestRef, Vec<LiveFile>)> = files.iter().map(|name| of(name)).collect();
        let mut again = Vec::new();
        for file in taken.iter().flat_map(|(_, files)| files) {
            let index = file.index.clone().unwrap();
            let mut theirs = Vec::new();
            for url in [&file.path, &index.path] {
                let at = url.strip_prefix(&store.url_for("")).unwrap();
                theirs.push(at.replace("ab-", "cd-"));
                store.store.copy(&store.key(at), &store.key(theirs.last().unwrap())).await.unwrap();
            }
            let index = IndexFile { path: store.url_for(&theirs[1]), ..index };
            again.push(DataFile { path: store.url_for(&theirs[0]), size: file.size, rows: file.rows, min_ts_ns: file.min_ts_ns, max_ts_ns: file.max_ts_ns, sorted: file.sorted, day: file.day, stats: None, index: Some(index), index_blob: None });
        }
        other.replace(&taken, &again).await.unwrap();
    }

    /// The memory a merge of old files was let have is given back however
    /// the merge ends: made, failed, or made and refused by the table; given
    /// up while it waits for its place; ended as its table is closed; and
    /// where nobody is told of its end, for its merger is gone, its task has
    /// panicked, or no task of it was begun.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_memory_a_merge_was_let_have_is_given_back_however_it_ends() {
        use std::sync::atomic::Ordering::Relaxed;
        use std::time::Duration;
        for way in ["made", "failed", "refused", "without a place", "closed", "left", "panicked", "not begun"] {
            let (store, watched, mut table, mut cfg) = four_old_files(&format!("ends-{}", way.replace(' ', "-"))).await;
            if way == "not begun" {
                // The runtime merges run on has ended, threads and all, and
                // takes no task.
                let gone = tokio::runtime::Builder::new_multi_thread().worker_threads(1).build().unwrap();
                cfg.runtime = gone.handle().clone();
                std::thread::spawn(move || drop(gone)).join().unwrap();
            }
            let metrics = Arc::new(crate::metrics::Metrics::default());
            let mut merger = crate::merger::Merger::new(cfg, store.clone(), Shape::Otel, false, metrics.clone(), None);
            let places = crate::merger::Places::new(1, 1);
            merger.share(&places);
            let place = places.old_taken().await;
            merger.plan(&mut table).await;
            assert_eq!((places.old_need() > 0, metrics.old_merges_in_flight.load(Relaxed)), (way != "not begun", 1), "{way}");
            let given_back = async || {
                let began = Instant::now();
                while places.old_need() > 0 {
                    assert!(began.elapsed() < Duration::from_secs(60), "{way}: {} bytes are still counted", places.old_need());
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            };
            match way {
                "without a place" => merger.leave(),
                "failed" => *watched.refuses.lock().unwrap() = Some("ab-00-000002".to_string()),
                "panicked" => watched.breaks.store(true, Relaxed),
                "closed" | "left" => drop(watched.answers.send_replace(false)),
                _ => {}
            }
            if way != "without a place" {
                drop(place);
            }
            match way {
                "closed" | "left" => {
                    let began = Instant::now();
                    while watched.reading() == 0 {
                        assert!(began.elapsed() < Duration::from_secs(60), "the rows are not asked for");
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                    assert!(places.old_need() > 0);
                    if way == "closed" {
                        merger.close(&mut table).await;
                    } else {
                        // Nobody can tell the merge to stop any more: it does.
                        drop(merger);
                    }
                }
                "panicked" | "not begun" => {}
                "refused" => {
                    // Its sources leave the table before what it made is put there.
                    let mut other = Table::open(store.clone(), TableOptions::default()).await.unwrap().unwrap();
                    let listed = other.list_files().await.unwrap();
                    let taken: Vec<(ManifestRef, Vec<LiveFile>)> = other.manifests().iter().cloned().zip(listed.iter().map(|files| files.to_vec())).take(1).collect();
                    other.drop_files(&taken).await.unwrap();
                    merger.drain_all(&mut table).await;
                }
                _ => merger.drain_all(&mut table).await,
            }
            given_back().await;
            assert_eq!((metrics.old_merges.load(Relaxed), metrics.merge_failures.load(Relaxed)), (u64::from(way == "made"), u64::from(way == "failed" || way == "refused")), "{way}");
            tokio::time::sleep(Duration::from_millis(5)).await;
            assert_eq!((places.old_need(), places.need()), (0, 0), "{way}");
        }
    }

    /// A merge that is under way when another writer takes a commit of it out
    /// of the table is ended at the next look at the table: what it would
    /// make could not be put there, and it holds its place and its memory for
    /// nothing. So it is with one that has no place yet. It is no failure, and
    /// is counted by itself.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_merge_a_commit_of_which_has_gone_is_ended_at_the_next_look() {
        use std::sync::atomic::Ordering::Relaxed;
        use std::time::Duration;
        let mut all = Vec::new();
        for (kind, old, waits) in [("a merge of old files", true, false), ("a merge of fresh commits", false, false), ("one that has no place", true, true)] {
            let (store, watched, mut table, mut cfg) = four_old_files(&format!("gone-{old}-{waits}")).await;
            if !old {
                cfg.policy = Policy { target_rows: 4000, old_target_rows: 0, ..cfg.policy };
            }
            let metrics = Arc::new(crate::metrics::Metrics::default());
            let mut merger = crate::merger::Merger::new(cfg, store.clone(), Shape::Otel, false, metrics.clone(), None);
            let places = crate::merger::Places::new(1, 1);
            merger.share(&places);
            let place = if waits { Some(places.old_taken().await) } else { None };
            watched.answers.send_replace(false);
            merger.plan(&mut table).await;
            assert_eq!([&metrics.old_merges_in_flight, &metrics.merges_in_flight].map(|count| count.load(Relaxed)), [u64::from(old), u64::from(!old)]);
            let began = Instant::now();
            while !waits && watched.reading() == 0 {
                assert!(began.elapsed() < Duration::from_secs(60), "the rows are not asked for");
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            assert!((places.need() > 0) != waits && (places.old_need() > 0) == old);
            written_again_by_another(&store, &["ab-00-000002.parquet"]).await;
            // A compactor's look: the newest version, and the merges that have
            // ended.
            assert!(table.refresh().await.unwrap());
            let look = Instant::now();
            merger.settle(&mut table, None).await;
            while !merger.idle() && look.elapsed() < crate::stops::ENDS_WITHIN {
                tokio::time::sleep(Duration::from_millis(1)).await;
                merger.settle(&mut table, None).await;
            }
            let ended = (merger.idle(), places.need() + places.old_need());
            drop(place);
            // One that goes on does so for as long as it takes.
            watched.answers.send_replace(true);
            merger.drain_all(&mut table).await;
            all.push((kind, ended, watched.read(), metrics.merge_failures.load(Relaxed)));
            // Where it was ended that is counted and said, and nothing waits.
            if ended.0 {
                assert_eq!((metrics.merges_overtaken.load(Relaxed), merger.failing(), merger.waits()), (1, vec![], Duration::ZERO), "{kind}");
                assert!(matches!(merger.told.as_slice(), [said] if said.contains("is ended where it was: another writer has taken a commit of it out of the table") && said.contains("(4 files of 4 commits, 4000 rows, the first ")), "{:?}", merger.told);
                // And what is left of its commits is merged with what is
                // beside it now.
                merger.plan(&mut table).await;
                merger.drain_all(&mut table).await;
                assert_eq!(table.list_files().await.unwrap().iter().flat_map(|files| files.iter().map(|file| file.rows)).collect::<Vec<_>>(), [4000], "{kind}");
            }
        }
        let right = [("a merge of old files", (true, 0), 0, 0), ("a merge of fresh commits", (true, 0), 0, 0), ("one that has no place", (true, 0), 0, 0)];
        assert_eq!(all, right, "whether it ended within {:?} of the look, and what memory was still counted; the reads of rows it was given; and the merges that failed", crate::stops::ENDS_WITHIN);
    }

    /// A merge of old files that is let go of while the thread that writes
    /// its rows is held is counted to need its memory for as long as that
    /// thread is there, and what it was fetching ahead is fetched no more.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_merge_let_go_of_is_counted_until_the_thread_of_its_rows_has_ended() {
        a_merge_let_go_of_with_a_thread_held("a part of a merge", "let-go-rows", false).await;
        // And where the rows have come, none of them is written any more.
        a_merge_let_go_of_with_a_thread_held("a part of a merge", "let-go-rows-there", true).await;
    }

    /// And as long as the one that writes its index is.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_merge_let_go_of_is_counted_until_the_thread_of_its_index_has_ended() {
        a_merge_let_go_of_with_a_thread_held("the index of a merge", "let-go-index", false).await;
    }

    /// And as long as the one is that reads its sources' directories, before
    /// any of the others is begun.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_merge_let_go_of_is_counted_until_the_thread_of_its_directories_has_ended() {
        a_merge_let_go_of_with_a_thread_held("the directories of a merge", "let-go-directories", false).await;
    }

    /// And so is one of files that are all in memory, which has one thread
    /// that makes the whole file.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_merge_of_files_at_hand_let_go_of_is_counted_until_its_thread_has_ended() {
        a_merge_let_go_of_with_a_thread_held("a merge at hand", "let-go-at-hand", false).await;
    }

    /// The merger has the bytes of all the table's files, as a server has
    /// those of its own fresh ones.
    async fn keeps_its_files(merger: &mut crate::merger::Merger, store: &Store, table: &mut Table) {
        for file in table.list_files().await.unwrap().iter().flat_map(|files| files.iter()) {
            let (data, index) = (fetch(store, &file.path).await.unwrap(), fetch(store, &file.index.as_ref().unwrap().path).await.unwrap());
            let (metadata, tokens) = (Arc::new(footer_of(&data, &file.path).unwrap()), crate::pipeline::BatchTokens::new(Vec::new(), 1, None));
            let relative_path = file.path.strip_prefix(&store.url_for("")).unwrap().to_string();
            let (rows, size, min_ts_ns, max_ts_ns) = (file.rows, file.size, file.min_ts_ns, file.max_ts_ns);
            merger.keep(&mut [crate::sink::StoredFile { relative_path, size, index: None, index_tail: 0, index_blob: None, summary: None, metadata, rows, min_ts_ns, max_ts_ns, day: None, tokens, kept: Some((data, Some(index))), waits: None }]);
        }
    }

    /// A merge that is ended for a commit it has lost is under way until the
    /// last of its threads has ended. Until then its memory is counted, and
    /// so are the bytes that were kept for it, and its other commits are in no
    /// other merge.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_merge_ended_for_a_lost_commit_is_under_way_until_its_threads_have_ended() {
        use std::sync::atomic::Ordering::Relaxed;
        use std::time::Duration;
        for (at, fresh) in [("a merge at hand", true), ("a part of a merge", false)] {
            let name = format!("overtaken-{fresh}");
            let (store, _, mut table, mut cfg) = four_old_files(&name).await;
            if fresh {
                cfg.policy = Policy { target_rows: 4000, old_target_rows: 0, ..cfg.policy };
                cfg.keep_bytes = u64::MAX;
            }
            let metrics = Arc::new(crate::metrics::Metrics::default());
            let mut merger = crate::merger::Merger::new(cfg, store.clone(), Shape::Otel, false, metrics.clone(), None);
            let places = crate::merger::Places::new(1, 1);
            merger.share(&places);
            if fresh {
                keeps_its_files(&mut merger, &store, &mut table).await;
            }
            let held = crate::stops::hold(at, &format!("memory:///{name}/"), 1);
            merger.plan(&mut table).await;
            held.reached().await;
            let counts = || [places.need(), metrics.merge_held_bytes.load(Relaxed), places.old_need()];
            let before = counts();
            assert_eq!(before.map(|count| count > 0), [true, fresh, !fresh], "{at}");
            written_again_by_another(&store, &["ab-00-000000.parquet"]).await;
            assert!(table.refresh().await.unwrap());
            for _ in 0..20 {
                merger.settle(&mut table, None).await;
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            assert_eq!((merger.idle(), merger.reading().len(), counts(), metrics.merges_overtaken.load(Relaxed)), (false, 4, before, 0), "{at}, held");
            held.let_go();
            let began = Instant::now();
            while !merger.idle() {
                assert!(began.elapsed() < crate::stops::ENDS_WITHIN, "{at}: it is under way {:?} after its thread was let go on", began.elapsed());
                merger.settle(&mut table, None).await;
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            assert_eq!((merger.reading().len(), counts(), metrics.merges_overtaken.load(Relaxed), metrics.merge_failures.load(Relaxed)), (0, [0; 3], 1, 0), "{at}");
        }
    }

    async fn a_merge_let_go_of_with_a_thread_held(at: &'static str, name: &str, there: bool) {
        use std::sync::atomic::Ordering::Relaxed;
        use std::time::Duration;
        let (store, watched, mut table, mut cfg) = four_old_files(name).await;
        let metrics = Arc::new(crate::metrics::Metrics::default());
        cfg.keep_bytes = u64::MAX;
        let mut merger = crate::merger::Merger::new(cfg, store.clone(), Shape::Otel, false, metrics.clone(), None);
        let places = crate::merger::Places::new(1, 1);
        merger.share(&places);
        if at == "a merge at hand" {
            keeps_its_files(&mut merger, &store, &mut table).await;
        }
        // The rows are asked for, and come or do not, and the thread is held.
        watched.answers.send_replace(there);
        let (held, walked) = (crate::stops::hold(at, &format!("memory:///{name}/"), 1), crate::stops::count("the terms of a merge", &format!("memory:///{name}/")));
        merger.plan(&mut table).await;
        held.reached().await;
        let began = Instant::now();
        // By the threads and the task it has beside the one that is held.
        let beside = matches!(at, "a part of a merge" | "the index of a merge");
        while beside && ((if there { watched.read() } else { watched.reading() }) < 4 || (at == "a part of a merge" && walked.came() == 0)) {
            assert!(began.elapsed() < Duration::from_secs(60), "the rows are not asked for");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        tokio::time::sleep(Duration::from_millis(if there { 20 } else { 0 })).await;
        let before = walked.came();
        let counts = || (places.old_need(), places.need(), metrics.merge_need_bytes.load(Relaxed));
        let needs = counts();
        assert!(needs.0 > 0 && needs.1 > 0 && needs.1 == needs.2, "{needs:?}");
        // The table is closed, which waits for none of it.
        let began = Instant::now();
        merger.close(&mut table).await;
        assert!(merger.idle() && merger.told.is_empty() && began.elapsed() < crate::stops::ENDS_WITHIN, "{:?} {:?}", merger.told, began.elapsed());
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!((counts(), watched.reading()), (needs, 0), "what the merge needs in each count, and the reads of rows under way, 100 ms after it was let go of with {at} held");
        // And the thread goes no further once it can go on, but where it makes
        // all of the file in one: nothing of it is stored either way.
        let sent = watched.sent();
        held.let_go();
        let began = Instant::now();
        while counts() != (0, 0, 0) {
            assert!(began.elapsed() < crate::stops::ENDS_WITHIN, "{at}: {:?} counted {:?} after the thread was let go on", counts(), began.elapsed());
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert_eq!((held.came(), walked.came() - before, watched.sent() - sent), (1, 0, 0));
    }

    /// The thread of a merge's index that waits for a step of one of its
    /// sources' waits no longer once the merge is let go of, whether or not
    /// the store ever answers, and what the merge holds is given back then.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_merge_let_go_of_waits_for_no_step_of_an_index_that_does_not_come() {
        use std::time::Duration;
        let name = "let-go-steps";
        let (store, watched, mut table, _) = four_old_files(name).await;
        let sources: Vec<MergeSource> = table.list_files().await.unwrap().iter().flat_map(|files| files.iter().cloned()).map(|file| MergeSource { file, kept: None }).collect();
        assert_eq!(sources.len(), 4);
        let how = Streaming { whole_index_bytes: 0, index_step_bytes: (1, 300), together: Together::NONE, ..Streaming::default() };
        // Held as it is about to wait for its fourth step, with the merge
        // well under way, until the store answers no more.
        let steps = crate::stops::hold("a step of an index", name, 4);
        let holds = Arc::new(());
        let mut merge = Box::pin(Work::new().holding(holds.clone()).whole(merge_streamed_in(&store, sources, Shape::Otel, true, 4, &how, Copying::None)));
        tokio::select! {
            biased;
            _ = &mut merge => panic!("the merge asked for no step of an index"),
            _ = steps.reached() => {}
        }
        watched.answers_of_indexes.send_replace(false);
        steps.let_go();
        // It takes what had come, and then waits.
        let (mut came, mut since) = (0, Instant::now());
        while watched.reading_indexes() == 0 || since.elapsed() < Duration::from_millis(100) {
            if steps.came() > came {
                (came, since) = (steps.came(), Instant::now());
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert!(Arc::strong_count(&holds) > 1);
        let began = Instant::now();
        drop(merge);
        while Arc::strong_count(&holds) > 1 || watched.reading_indexes() > 0 {
            assert!(began.elapsed() < crate::stops::ENDS_WITHIN, "the thread waits still, {:?} after the merge was let go of", began.elapsed());
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        // It may have been about to wait for another when it was told.
        assert!(steps.came() <= came + 1, "{} steps after {came}", steps.came());
    }

    /// A section of an index in the store is read forward a step at a time
    /// and gives the bytes asked for, whatever is asked: within a step,
    /// across steps, more than is read ahead, after a gap, past the
    /// section's end, and back where it has been.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_section_read_forward_gives_the_bytes_asked_for() {
        let dir = std::env::temp_dir().join(format!("siglake-forward-{}", uuid::Uuid::now_v7().simple()));
        let spec: SinkSpec = format!("file://{}", dir.display()).parse().unwrap();
        let store = Store::open(&spec, "us-west-2").unwrap().unwrap();
        let bytes: Vec<u8> = (0..200_000u32).map(|i| (i.wrapping_mul(2_654_435_761) >> 13) as u8).collect();
        let key = store.key("index/section.bin");
        store.store.put(&key, Bytes::from(bytes.clone()).into()).await.unwrap();
        let of = InStore { store: store.clone(), key, blob_at: 0, step: (1, 1000), runtime: tokio::runtime::Handle::current(), waited: Default::default() };
        tokio::task::spawn_blocking(move || {
            let mut forward = Forward::new(10_000..150_000, of.step);
            assert_eq!(forward.step, 1000);
            // Its first steps are asked for before anything is read.
            forward.begin(&of);
            assert_eq!((forward.coming.len(), forward.next), (AHEAD, 12_000));
            for range in [10_000..10_010, 10_010..10_990, 10_995..13_500, 13_500..13_500, 20_000..20_001, 20_001..60_000, 60_000..60_500, 149_990..150_000, 150_000..150_050, 12_000..12_100, 12_100..12_300u64] {
                // What is long is asked for whole before it is read, as a
                // term's long lists are; what is asked for already is not
                // asked for again.
                if range.end - range.start > 5000 {
                    forward.want(&of, range.clone());
                    assert!(forward.next >= range.end && forward.coming.len() <= AHEAD + 1);
                    let next = forward.next;
                    forward.want(&of, range.clone());
                    assert_eq!(forward.next, next);
                }
                let got = forward.read(&of, range.clone()).unwrap();
                assert!(got.as_ref() == &bytes[range.start as usize..range.end as usize], "bytes {range:?}");
                // It holds what was asked for and a step either side, with
                // no more than a few requests under way, none past the end.
                let held: u64 = forward.here.iter().map(|(_, bytes)| bytes.len() as u64).sum();
                assert!(range.is_empty() || held <= range.end - range.start + 2 * forward.step, "{held} bytes held after {range:?}");
                assert!(forward.coming.len() <= AHEAD && forward.next <= forward.end.max(range.end));
            }
            // What the file does not hold is not given.
            assert!(forward.read(&of, 199_990..200_010).is_err());
            assert!(of.waited.load(std::sync::atomic::Ordering::Relaxed) > 0);
        })
        .await
        .unwrap();
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A server puts its merged files of days long past together again, one
    /// merge at a time and counted apart from the merges behind ingest, and
    /// every row is still there once.
    #[tokio::test]
    async fn a_server_puts_old_merged_files_together() {
        use crate::merger::{MergeConfig, Merger};
        use std::sync::atomic::Ordering::Relaxed;
        let dir = std::env::temp_dir().join(format!("siglake-old-{}", uuid::Uuid::now_v7().simple()));
        let spec: SinkSpec = format!("file://{}", dir.display()).parse().unwrap();
        let store = Store::open(&spec, "us-west-2").unwrap().unwrap();
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        // Sixteen commits of two files of a thousand rows.
        let mut expected = Vec::new();
        for commit in 0..16usize {
            let mut files = Vec::new();
            for file in 0..2usize {
                let batch = batch((2 * commit + file) * 10_000, 1000);
                let source = source(&batch, "time-buckets,group-counts,seg3");
                expected.push(batch);
                let name = format!("ab-00-{:06}", 2 * commit + file);
                let (data, index) = (format!("data/{name}.parquet"), format!("index/{name}.puffin"));
                store.store.put(&store.key(&data), source.data.clone().into()).await.unwrap();
                let sidecar = source.index.clone().unwrap();
                store.store.put(&store.key(&index), sidecar.clone().into()).await.unwrap();
                files.push(DataFile {
                    path: store.url_for(&data),
                    size: source.data.len() as u64,
                    rows: source.file.rows,
                    min_ts_ns: source.file.min_ts_ns,
                    max_ts_ns: source.file.max_ts_ns,
                    sorted: true,
                    day: None,
                    stats: None,
                    index: Some(IndexFile { path: store.url_for(&index), size: sidecar.len() as u64, tail: crate::index::index_tail(&sidecar) }),
                    index_blob: None,
                });
            }
            table.append(&files, None).await.unwrap();
        }
        // The test's rows are all of one hour, so every file counts as old:
        // a file is old here whatever its rows' times.
        let policy = Policy { target_rows: 4000, merge_factor: 2, max_merge_factor: 12, min_level_rows: 100, old_target_rows: 16_000, old_after_ns: -1, fold_late: false, max_file_bytes: 0 };
        let cfg = MergeConfig { policy, jobs: 1, old_jobs: 1, fetches: 4, keep_bytes: 0, left_after: None, quiet: None, runtime: tokio::runtime::Handle::current(), fold: None };
        let metrics = Arc::new(crate::metrics::Metrics::default());
        let mut merger = Merger::new(cfg.clone(), store.clone(), Shape::Otel, false, metrics.clone(), None);
        async fn rows_of_files(table: &mut Table) -> Vec<u64> {
            let mut files: Vec<u64> = table.list_files().await.unwrap().iter().flat_map(|files| files.iter().map(|f| f.rows)).collect();
            files.sort();
            files
        }

        // With a store that fails every read, a merge fails and none
        // begins at once after it: after a while one does, and fails again.
        let failing = Store { store: crate::faults::failing(store.store.clone(), "get=1"), ..store.clone() };
        let failed = Arc::new(crate::metrics::Metrics::default());
        let mut unlucky = Merger::new(cfg.clone(), failing, Shape::Otel, false, failed.clone(), None);
        unlucky.plan(&mut table).await;
        assert!(!unlucky.idle());
        unlucky.drain(&mut table).await;
        let failures = failed.merge_failures.load(Relaxed);
        assert!(failures >= 1 && unlucky.idle() && !unlucky.waits().is_zero());
        unlucky.plan(&mut table).await;
        assert!(unlucky.idle(), "a merge began at once after one that failed");
        assert_eq!(unlucky.plan_quiet(&mut table).await, None);
        tokio::time::sleep(unlucky.waits()).await;
        unlucky.plan(&mut table).await;
        assert!(!unlucky.idle());
        unlucky.drain(&mut table).await;
        assert!(failed.merge_failures.load(Relaxed) > failures);
        assert_eq!((failed.merges.load(Relaxed), rows_of_files(&mut table).await.len()), (0, 32));
        drop(unlucky);

        // A table closed while its merges wait for a place they share with
        // other tables: they are given up, nothing has failed, nothing is
        // waited for and the table is as it was.
        let places = crate::merger::Places::new(1, 1);
        let place = places.taken().await;
        let closing = Arc::new(crate::metrics::Metrics::default());
        let mut closed = Merger::new(cfg.clone(), store.clone(), Shape::Otel, false, closing.clone(), None);
        closed.share(&places);
        closed.plan(&mut table).await;
        assert!(!closed.idle());
        closed.leave();
        tokio::time::timeout(std::time::Duration::from_secs(10), closed.drain(&mut table)).await.expect("a merge that had not begun was waited for");
        assert!(closed.idle() && closed.waits().is_zero());
        assert_eq!((closing.merge_failures.load(Relaxed), closing.merges.load(Relaxed), rows_of_files(&mut table).await.len()), (0, 0, 32));
        drop((closed, place));

        // Behind ingest: the commits become files of four thousand rows.
        merger.plan(&mut table).await;
        merger.drain(&mut table).await;
        assert_eq!(rows_of_files(&mut table).await, [4000; 8]);
        assert_eq!((metrics.rows_merged.load(Relaxed), metrics.old_merges.load(Relaxed)), (32_000, 0));

        // A merge of old files that has begun and has no place, another
        // table of the process having it: its rows wait as those of a merge
        // that has not begun do, and are counted with them until it has
        // the place or is given up.
        let places = crate::merger::Places::new(1, 1);
        let place = places.old_taken().await;
        let behind = Arc::new(crate::metrics::Metrics::default());
        let mut queued = Merger::new(cfg.clone(), store.clone(), Shape::Otel, false, behind.clone(), None);
        queued.share(&places);
        queued.plan(&mut table).await;
        let (begun, waiting) = (behind.merge_rows_under_way.load(Relaxed), behind.old_rows_waiting.load(Relaxed));
        assert_eq!(behind.old_merges_in_flight.load(Relaxed), 1);
        assert!(begun > 0 && waiting >= begun, "{begun} rows of a merge without a place, {waiting} said to wait");
        queued.leave();
        tokio::time::timeout(std::time::Duration::from_secs(10), queued.drain_all(&mut table)).await.expect("a merge of old files that had not begun was waited for");
        assert_eq!(behind.old_rows_waiting.load(Relaxed), waiting - begun);
        drop((queued, place));
        assert_eq!((behind.old_rows_waiting.load(Relaxed), behind.merge_failures.load(Relaxed), rows_of_files(&mut table).await), (0, 0, vec![4000; 8]));

        // Then the old files, one merge at a time. A server that stops does
        // not wait for such a merge.
        merger.plan(&mut table).await;
        assert_eq!((metrics.old_merges_in_flight.load(Relaxed), metrics.merges_in_flight.load(Relaxed)), (1, 0));
        // This one has its place: it is at work, and its rows wait no longer.
        assert_eq!(metrics.merge_rows_under_way.load(Relaxed), begun);
        let had = std::time::Instant::now();
        while metrics.old_rows_waiting.load(Relaxed) != waiting - begun {
            assert!(had.elapsed() < std::time::Duration::from_secs(10), "{} rows wait, of a merge with its place", metrics.old_rows_waiting.load(Relaxed));
            tokio::task::yield_now().await;
        }
        merger.drain(&mut table).await;
        assert!(!merger.idle());
        let mut merges = 0;
        while !merger.idle() {
            merger.drain_all(&mut table).await;
            merges += 1;
            let files = rows_of_files(&mut table).await;
            assert_eq!(files.iter().sum::<u64>(), 32_000, "{files:?}");
            merger.plan(&mut table).await;
            assert!(metrics.old_merges_in_flight.load(Relaxed) <= 1);
        }
        // What is left under half the target is less than one more merge's worth.
        let files = rows_of_files(&mut table).await;
        assert!(files.iter().any(|&rows| rows >= 16_000), "{files:?}");
        assert!(files.iter().filter(|&&rows| rows < 8000).sum::<u64>() < 16_000, "{files:?}");
        assert_eq!(metrics.old_merges.load(Relaxed), merges);
        assert_eq!(metrics.old_rows_merged.load(Relaxed), files.iter().filter(|&&rows| rows >= 16_000).sum::<u64>());
        assert_eq!((metrics.rows_merged.load(Relaxed), metrics.merge_failures.load(Relaxed)), (32_000, 0));

        // Every row is there once.
        let snapshot = crate::iceberg::read_snapshot(&store, Shape::Otel).await.unwrap().unwrap();
        assert_eq!((snapshot.rows, snapshot.files.len()), (32_000, files.len()));
        let mut read = Vec::new();
        for file in &snapshot.files {
            assert!(was_merged(&file.path) && file.index.is_some());
            let relative = file.path.strip_prefix(store.url.trim_end_matches('/')).unwrap().trim_start_matches('/');
            let bytes = store.store.get(&store.key(relative)).await.unwrap().bytes().await.unwrap();
            let reader = ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap().with_batch_size(100_000).build().unwrap();
            read.extend(reader.collect::<Result<Vec<RecordBatch>, _>>().unwrap());
        }
        let (mut found, mut wanted) = (bodies(&read), bodies(&expected));
        found.sort();
        wanted.sort();
        assert_eq!(found, wanted);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn two_writers_of_one_table_each_merge_their_own_commits() {
        use crate::iceberg::manifest_writer;
        use crate::merger::{MergeConfig, Merger};
        let dir = std::env::temp_dir().join(format!("siglake-writers-{}", uuid::Uuid::now_v7().simple()));
        let spec: SinkSpec = format!("file://{}", dir.display()).parse().unwrap();
        let store = Store::open(&spec, "us-west-2").unwrap().unwrap();
        let mut a = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        let mut b = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        a.write_as(Some("a"));
        b.write_as(Some("b"));
        // Two commits of two files from each, turn about: each handle finds
        // the other's commit in its way and tries again on top of it.
        let mut expected = Vec::new();
        for commit in 0..4usize {
            let mut files = Vec::new();
            for worker in 0..2usize {
                let batch = batch(commit * 2000 + worker * 1000, 1000);
                expected.push(batch.clone());
                let source = source(&batch, "time-buckets,group-counts,seg3");
                let name = format!("{commit}-{worker}");
                let (data, index) = (format!("data/{name}.parquet"), format!("index/{name}.puffin"));
                store.store.put(&store.key(&data), source.data.clone().into()).await.unwrap();
                let sidecar = source.index.clone().unwrap();
                store.store.put(&store.key(&index), sidecar.clone().into()).await.unwrap();
                files.push(DataFile {
                    path: store.url_for(&data),
                    size: source.data.len() as u64,
                    rows: 1000,
                    min_ts_ns: source.file.min_ts_ns,
                    max_ts_ns: source.file.max_ts_ns,
                    sorted: true,
                    day: None,
                    stats: None,
                    index: Some(IndexFile { path: store.url_for(&index), size: sidecar.len() as u64, tail: crate::index::index_tail(&sidecar) }),
                    index_blob: None,
                });
            }
            let table = if commit % 2 == 0 { &mut a } else { &mut b };
            let outcome = table.append(&files, None).await.unwrap();
            // Each loses once to the other's commit, and from then on looks
            // for the other's versions before it commits.
            assert_eq!(outcome.conflicts, u32::from(commit == 1 || commit == 2), "commit {commit}");
        }
        let writers = |table: &Table| table.manifests().iter().map(|m| manifest_writer(&m.path).map(str::to_owned)).collect::<Vec<_>>();
        let (wa, wb) = (Some("a".to_string()), Some("b".to_string()));
        assert_eq!(writers(&b), [wa.clone(), wb.clone(), wa.clone(), wb.clone()]);

        // Two commits of one size are due. `a` merges its two and leaves
        // the two of `b` where they are, though it sees all four.
        let policy = Policy { target_rows: 4000, merge_factor: 2, max_merge_factor: 12, min_level_rows: 100_000, ..Policy::default() };
        let merger = |writer: &str| {
            let cfg = MergeConfig { policy, jobs: 1, old_jobs: 1, fetches: 4, keep_bytes: 0, left_after: None, quiet: None, runtime: tokio::runtime::Handle::current(), fold: None };
            Merger::new(cfg, store.clone(), Shape::Otel, false, Arc::new(crate::metrics::Metrics::default()), Some(writer.to_string()))
        };
        a.refresh().await.unwrap();
        let before: Vec<String> = a.manifests().iter().map(|m| m.path.clone()).collect();
        let mut merger_a = merger("a");
        merger_a.plan(&mut a).await;
        merger_a.drain(&mut a).await;
        let after: Vec<String> = a.manifests().iter().map(|m| m.path.clone()).collect();
        assert_eq!(writers(&a), [wa.clone(), wb.clone(), wb.clone()]);
        assert_eq!(after[1..], [before[1].clone(), before[3].clone()]);
        // What it made is its own, and at the target: nothing more is due.
        merger_a.plan(&mut a).await;
        merger_a.drain(&mut a).await;
        assert_eq!(a.manifests().iter().map(|m| m.path.clone()).collect::<Vec<_>>(), after);

        // `b` has not looked at the table since its last commit. Its merge
        // lands on top of the merge of `a`.
        let mut merger_b = merger("b");
        merger_b.plan(&mut b).await;
        merger_b.drain(&mut b).await;
        assert_eq!(writers(&b), [wa.clone(), wb.clone()]);
        assert_eq!(b.manifests()[0].path, after[0]);

        // A reader finds two files and every row.
        let snapshot = crate::iceberg::read_snapshot(&store, Shape::Otel).await.unwrap().unwrap();
        assert_eq!((snapshot.rows, snapshot.files.len()), (8000, 2));
        let mut read = Vec::new();
        for file in &snapshot.files {
            let relative = file.path.strip_prefix(store.url.trim_end_matches('/')).unwrap().trim_start_matches('/');
            let bytes = store.store.get(&store.key(relative)).await.unwrap().bytes().await.unwrap();
            let reader = ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap().with_batch_size(100_000).build().unwrap();
            read.extend(reader.collect::<Result<Vec<RecordBatch>, _>>().unwrap());
        }
        let (mut found, mut wanted) = (bodies(&read), bodies(&expected));
        found.sort();
        wanted.sort();
        assert_eq!(found, wanted);

        // Four commits found another in their way, and each took back the
        // manifest list it had stored for the attempt: there is one for
        // each of the six commits that landed.
        let lists = std::fs::read_dir(dir.join("metadata")).unwrap().filter(|entry| entry.as_ref().unwrap().file_name().to_string_lossy().starts_with("snap-")).count();
        assert_eq!(lists, 6);

        // The handle of `a` is a version behind. Brought up to date, it
        // finds the fixed name already holding the newest list.
        assert!(a.refresh().await.unwrap());
        assert!(!a.refresh().await.unwrap());
        assert!(!a.republish().await.unwrap());
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A writer has left when its newest manifest is older than it is
    /// waited for. One without a name, and the asker, never have.
    #[test]
    fn a_writer_has_left_when_its_newest_manifest_is_old() {
        let commit = |ms: i64, writer: Option<&str>| -> Commit {
            let path = format!("s3://b/t/metadata/{ms:012x}7{:019x}{}-m0.avro", 0, writer.map(|w| format!("-{w}")).unwrap_or_default());
            (ManifestRef { path, length: 0, sequence_number: 0, min_sequence_number: 0, added_snapshot_id: 0, added_files: 0, existing_files: 0, deleted_files: 0, added_rows: 0, existing_rows: 0, deleted_rows: 0, days: None }, Arc::new(Vec::new()))
        };
        let commits = [commit(1_000, Some("a")), commit(5_000, Some("b")), commit(9_000, Some("a")), commit(2_000, Some("c")), commit(1_000, None), commit(3_000, Some("me"))];
        // `a` wrote a second ago, `b` five, `c` eight: after three, `b` and `c` have left.
        assert_eq!(left_writers(&commits, "me", 10_000, 3_000), ["b", "c"]);
        assert_eq!(left_writers(&commits, "me", 10_000, 6_000), ["c"]);
        assert_eq!(left_writers(&commits, "me", 10_000, 8_000), Vec::<String>::new());
        assert_eq!(left_writers(&commits, "b", 20_000, 3_000), ["a", "c", "me"]);
        // A manifest that does not say when it was written says nothing.
        let unnamed = [(ManifestRef { path: "s3://b/t/metadata/m0.avro".to_string(), ..commits[0].0.clone() }, Arc::new(Vec::new()))];
        assert_eq!(left_writers(&unnamed, "me", 10_000, 0), Vec::<String>::new());
    }

    /// The server that keeps the table merges what a writer that has left
    /// had waiting, and no other server does.
    #[tokio::test]
    async fn the_keeper_of_a_table_merges_what_a_writer_that_left_had_waiting() {
        use crate::iceberg::manifest_writer;
        use crate::merger::{MergeConfig, Merger};
        use std::sync::atomic::Ordering::Relaxed;
        use std::time::Duration;
        let dir = std::env::temp_dir().join(format!("siglake-left-{}", uuid::Uuid::now_v7().simple()));
        let spec: SinkSpec = format!("file://{}", dir.display()).parse().unwrap();
        let store = Store::open(&spec, "us-west-2").unwrap().unwrap();
        let mut a = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        let mut b = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        a.write_as(Some("a"));
        b.write_as(Some("b"));
        // Four commits of two files from `a`, then one from `b`.
        let mut expected = Vec::new();
        for commit in 0..5usize {
            let mut files = Vec::new();
            for worker in 0..2usize {
                let batch = batch(commit * 2000 + worker * 1000, 1000);
                expected.push(batch.clone());
                let source = source(&batch, "time-buckets,group-counts,seg3");
                let name = format!("{commit}-{worker}");
                let (data, index) = (format!("data/{name}.parquet"), format!("index/{name}.puffin"));
                store.store.put(&store.key(&data), source.data.clone().into()).await.unwrap();
                let sidecar = source.index.clone().unwrap();
                store.store.put(&store.key(&index), sidecar.clone().into()).await.unwrap();
                files.push(DataFile {
                    path: store.url_for(&data),
                    size: source.data.len() as u64,
                    rows: 1000,
                    min_ts_ns: source.file.min_ts_ns,
                    max_ts_ns: source.file.max_ts_ns,
                    sorted: true,
                    day: None,
                    stats: None,
                    index: Some(IndexFile { path: store.url_for(&index), size: sidecar.len() as u64, tail: crate::index::index_tail(&sidecar) }),
                    index_blob: None,
                });
            }
            let table = if commit < 4 { &mut a } else { &mut b };
            table.append(&files, None).await.unwrap();
        }
        let writers = |table: &Table| table.manifests().iter().map(|m| manifest_writer(&m.path).unwrap_or("").to_string()).collect::<Vec<_>>();
        async fn rows_of_files(table: &mut Table) -> Vec<u64> {
            let mut files: Vec<u64> = table.list_files().await.unwrap().iter().flat_map(|files| files.iter().map(|f| f.rows)).collect();
            files.sort();
            files
        }
        assert_eq!(writers(&b), ["a", "a", "a", "a", "b"]);
        let policy = Policy { target_rows: 4000, merge_factor: 2, max_merge_factor: 12, min_level_rows: 100_000, ..Policy::default() };
        let merger = |left_after: Option<Duration>| {
            let cfg = MergeConfig { policy, jobs: 1, old_jobs: 1, fetches: 4, keep_bytes: 0, left_after, quiet: None, runtime: tokio::runtime::Handle::current(), fold: None };
            let metrics = Arc::new(crate::metrics::Metrics::default());
            (Merger::new(cfg, store.clone(), Shape::Otel, false, metrics.clone(), Some("b".to_string())), metrics)
        };
        tokio::time::sleep(Duration::from_millis(20)).await;

        // `b` does not keep the table: the commits of `a` are not its own.
        let (mut other, metrics) = merger(Some(Duration::ZERO));
        other.plan(&mut b).await;
        other.drain(&mut b).await;
        assert_eq!(writers(&b), ["a", "a", "a", "a", "b"]);
        assert_eq!((metrics.left_writers.load(Relaxed), metrics.left_merges.load(Relaxed)), (0, 0));

        // It keeps the table, and `a` committed a moment ago: not yet.
        let (mut early, metrics) = merger(Some(Duration::from_secs(3600)));
        early.keeps(true);
        early.plan(&mut b).await;
        early.drain(&mut b).await;
        assert_eq!(writers(&b), ["a", "a", "a", "a", "b"]);
        assert_eq!((metrics.left_writers.load(Relaxed), metrics.left_merges.load(Relaxed)), (0, 0));
        // Nor ever, when it is told not to.
        let (mut never, _) = merger(None);
        never.keeps(true);
        never.plan(&mut b).await;
        never.drain(&mut b).await;
        assert_eq!(rows_of_files(&mut b).await, [1000; 10]);

        // `a` has been gone for longer than it is waited for: its commits
        // become files at the target, under the name of `b`.
        let (mut keeper, metrics) = merger(Some(Duration::ZERO));
        keeper.keeps(true);
        keeper.plan(&mut b).await;
        assert_eq!(metrics.left_writers.load(Relaxed), 1);
        assert!(metrics.left_merges.load(Relaxed) >= 1);
        keeper.drain(&mut b).await;
        assert!(writers(&b).iter().all(|writer| writer == "b"), "{:?}", writers(&b));
        assert_eq!(rows_of_files(&mut b).await, [1000, 1000, 4000, 4000]);
        let begun = metrics.left_merges.load(Relaxed);
        // Nobody has left now, and nothing more is due.
        keeper.plan(&mut b).await;
        keeper.drain(&mut b).await;
        assert_eq!((metrics.left_writers.load(Relaxed), metrics.left_merges.load(Relaxed), metrics.merge_failures.load(Relaxed)), (0, begun, 0));
        assert_eq!(rows_of_files(&mut b).await, [1000, 1000, 4000, 4000]);

        // `a` comes back to a table whose files are not those it left, and
        // finds nothing of its own to merge. A reader finds every row once.
        a.refresh().await.unwrap();
        let cfg = MergeConfig { policy, jobs: 1, old_jobs: 1, fetches: 4, keep_bytes: 0, left_after: None, quiet: None, runtime: tokio::runtime::Handle::current(), fold: None };
        let mut back = Merger::new(cfg, store.clone(), Shape::Otel, false, Arc::new(crate::metrics::Metrics::default()), Some("a".to_string()));
        back.plan(&mut a).await;
        back.drain(&mut a).await;
        let snapshot = crate::iceberg::read_snapshot(&store, Shape::Otel).await.unwrap().unwrap();
        assert_eq!((snapshot.rows, snapshot.files.len()), (10_000, 4));
        let mut read = Vec::new();
        for file in &snapshot.files {
            let relative = file.path.strip_prefix(store.url.trim_end_matches('/')).unwrap().trim_start_matches('/');
            let bytes = store.store.get(&store.key(relative)).await.unwrap().bytes().await.unwrap();
            let reader = ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap().with_batch_size(100_000).build().unwrap();
            read.extend(reader.collect::<Result<Vec<RecordBatch>, _>>().unwrap());
        }
        let (mut found, mut wanted) = (bodies(&read), bodies(&expected));
        found.sort();
        wanted.sort();
        assert_eq!(found, wanted);
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A compactor puts the old files of every writer together, as many
    /// merges at once as it was told, and leaves the writers' fresh commits
    /// to them unless it was told to take every merge.
    #[tokio::test]
    async fn a_compactor_takes_the_old_files_of_every_writer() {
        use crate::iceberg::manifest_writer;
        use crate::merger::{MergeConfig, Merger, Scope};
        use std::sync::atomic::Ordering::Relaxed;
        async fn commit_of(store: &Store, table: &mut Table, name: &str, first: usize, files: usize, rows: usize, expected: &mut Vec<RecordBatch>) {
            let mut added = Vec::new();
            for file in 0..files {
                let batch = batch(first + file * rows, rows);
                let source = source(&batch, "time-buckets,group-counts,seg3");
                let name = format!("{name}-{file}");
                let (data, index) = (format!("data/{name}.parquet"), format!("index/{name}.puffin"));
                store.store.put(&store.key(&data), source.data.clone().into()).await.unwrap();
                let sidecar = source.index.clone().unwrap();
                store.store.put(&store.key(&index), sidecar.clone().into()).await.unwrap();
                added.push(DataFile {
                    path: store.url_for(&data),
                    size: source.data.len() as u64,
                    rows: source.file.rows,
                    min_ts_ns: source.file.min_ts_ns,
                    max_ts_ns: source.file.max_ts_ns,
                    sorted: true,
                    day: None,
                    stats: None,
                    index: Some(IndexFile { path: store.url_for(&index), size: sidecar.len() as u64, tail: crate::index::index_tail(&sidecar) }),
                    index_blob: None,
                });
                expected.push(batch);
            }
            table.append(&added, None).await.unwrap();
        }
        async fn rows_of_files(table: &mut Table) -> Vec<u64> {
            let mut files: Vec<u64> = table.list_files().await.unwrap().iter().flat_map(|files| files.iter().map(|f| f.rows)).collect();
            files.sort();
            files
        }
        let dir = std::env::temp_dir().join(format!("siglake-scope-{}", uuid::Uuid::now_v7().simple()));
        let spec: SinkSpec = format!("file://{}", dir.display()).parse().unwrap();
        let store = Store::open(&spec, "us-west-2").unwrap().unwrap();
        let mut a = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        let mut b = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        a.write_as(Some("a"));
        b.write_as(Some("b"));
        // Eight commits of one file at the target, as two servers' merges
        // behind ingest leave them, turn about; then two fresh commits of
        // two small files from `a`.
        let mut expected = Vec::new();
        for at in 0..8usize {
            let table = if at % 2 == 0 { &mut a } else { &mut b };
            commit_of(&store, table, &format!("merged-{at}"), at * 10_000, 1, 4000, &mut expected).await;
        }
        for at in 8..10usize {
            commit_of(&store, &mut a, &format!("fresh-{at}"), at * 10_000, 2, 1000, &mut expected).await;
        }
        let writers = |table: &Table| table.manifests().iter().map(|m| manifest_writer(&m.path).unwrap_or("").to_string()).collect::<Vec<_>>();
        // The test's rows are all of one hour: a file is old here whatever
        // its rows' times.
        let policy = Policy { target_rows: 4000, merge_factor: 2, max_merge_factor: 12, min_level_rows: 100, old_target_rows: 16_000, old_after_ns: -1, fold_late: false, max_file_bytes: 0 };
        let cfg = MergeConfig { policy, jobs: 1, old_jobs: 2, fetches: 4, keep_bytes: 0, left_after: None, quiet: None, runtime: tokio::runtime::Handle::current(), fold: None };
        let mut c = Table::open(store.clone(), TableOptions::default()).await.unwrap().unwrap();
        c.write_as(Some("c"));
        assert_eq!(writers(&c), ["a", "b", "a", "b", "a", "b", "a", "b", "a", "a"]);

        // Beside servers that merge their own: the old files, both merges
        // at once, and nothing of the fresh commits.
        let metrics = Arc::new(crate::metrics::Metrics::default());
        let mut old = Merger::new(cfg.clone(), store.clone(), Shape::Otel, false, metrics.clone(), Some("c".to_string()));
        old.take(Scope::Old, u64::MAX);
        old.keeps(true);
        old.plan(&mut c).await;
        assert_eq!((metrics.old_merges_in_flight.load(Relaxed), metrics.merges_in_flight.load(Relaxed), metrics.merge_rows_under_way.load(Relaxed)), (2, 0, 32_000));
        old.drain_all(&mut c).await;
        assert_eq!(rows_of_files(&mut c).await, [1000, 1000, 1000, 1000, 16_000, 16_000]);
        assert_eq!(writers(&c).iter().filter(|writer| *writer == "a").count(), 2, "{:?}", writers(&c));
        assert!(writers(&c).iter().all(|writer| writer == "a" || writer == "c"), "{:?}", writers(&c));
        assert_eq!((metrics.old_merges.load(Relaxed), metrics.old_rows_merged.load(Relaxed), metrics.merges.load(Relaxed)), (2, 32_000, 0));
        assert_eq!((metrics.merge_rows_under_way.load(Relaxed), metrics.merge_failures.load(Relaxed)), (0, 0));
        // Nothing more is due to it.
        old.plan(&mut c).await;
        assert!(old.idle());

        // Beside servers that merge nothing: the fresh commits too.
        let metrics = Arc::new(crate::metrics::Metrics::default());
        let mut all = Merger::new(cfg, store.clone(), Shape::Otel, false, metrics.clone(), Some("c".to_string()));
        all.take(Scope::All, u64::MAX);
        all.plan(&mut c).await;
        all.drain_all(&mut c).await;
        assert_eq!(rows_of_files(&mut c).await, [4000, 16_000, 16_000]);
        assert!(writers(&c).iter().all(|writer| writer == "c"), "{:?}", writers(&c));
        assert_eq!((metrics.merges.load(Relaxed), metrics.old_merges.load(Relaxed), metrics.merge_failures.load(Relaxed)), (1, 0, 0));

        // A reader finds every row once.
        let snapshot = crate::iceberg::read_snapshot(&store, Shape::Otel).await.unwrap().unwrap();
        assert_eq!((snapshot.rows, snapshot.files.len()), (36_000, 3));
        let mut read = Vec::new();
        for file in &snapshot.files {
            let relative = file.path.strip_prefix(store.url.trim_end_matches('/')).unwrap().trim_start_matches('/');
            let bytes = store.store.get(&store.key(relative)).await.unwrap().bytes().await.unwrap();
            let reader = ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap().with_batch_size(100_000).build().unwrap();
            read.extend(reader.collect::<Result<Vec<RecordBatch>, _>>().unwrap());
        }
        let (mut found, mut wanted) = (bodies(&read), bodies(&expected));
        found.sort();
        wanted.sort();
        assert_eq!(found, wanted);
        std::fs::remove_dir_all(&dir).ok();
    }

    /// An index file of `rows` rows that holds each of `claims`' words,
    /// given in byte order, in every row, and says that the word's
    /// positions take so many bytes before compression: one small frame
    /// stored on its own. A merge has of a source's positions what its
    /// directory says, and carries the long ones over without opening
    /// them; an index that held so much in truth could not be made here.
    fn index_of_claims(rows: u32, claims: &[(&str, u32)]) -> Vec<u8> {
        let mut builder = Seg3Builder::new(rows, true).unwrap();
        let stands = vec![1u8; rows as usize];
        let frames = builder.frame(&stands).unwrap();
        // Every row, as the differences between them.
        let postings: Vec<u8> = (0..rows).map(|row| u8::from(row > 0)).collect();
        for &(word, claimed) in claims {
            builder.term(word.as_bytes(), rows, &postings, Some(Positions::Stored { frames: &frames, raw_len: claimed, crc: crc32fast::hash(&stands) })).unwrap();
        }
        let (blob, terms) = builder.finish().unwrap();
        assert_eq!(terms, claims.len() as u64);
        index::puffin_file(SEG4_BLOB_TYPE, 10, &blob, None, &[]).unwrap()
    }

    /// The same of one word, `n`.
    fn index_claiming(rows: u32, claimed: u32) -> Vec<u8> {
        index_of_claims(rows, &[("n", claimed)])
    }

    /// A source of `rows` rows with such an index in place of its own.
    fn source_claiming(first: usize, rows: usize, claimed: u32) -> Source {
        let mut source = source(&batch(first, rows), "time-buckets,group-counts,seg3,positions");
        source.index = Some(index_claiming(rows as u32, claimed).into());
        source
    }

    /// A table in a directory of its own, of `commits` commits of one such
    /// file of four thousand rows each; and the stored bytes of each file.
    pub(crate) async fn table_claiming(commits: usize, claimed: u32) -> (std::path::PathBuf, Store, Table, Vec<u64>) {
        table_claiming_in(&[""], commits, claimed).await
    }

    /// The same, with those commits once for each of `lanes`, which are
    /// what the names of a lane's files begin with: nothing, or `late-`
    /// for late rows. The files of one lane hold what the others' hold.
    async fn table_claiming_in(lanes: &[&str], commits: usize, claimed: u32) -> (std::path::PathBuf, Store, Table, Vec<u64>) {
        let dir = std::env::temp_dir().join(format!("siglake-merge-positions-{}", uuid::Uuid::now_v7().simple()));
        let spec: SinkSpec = format!("file://{}", dir.display()).parse().unwrap();
        let store = Store::open(&spec, "us-west-2").unwrap().unwrap();
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        let mut sizes = Vec::new();
        for commit in 0..commits {
            let source = source_claiming(commit * 10_000, 4000, claimed);
            for lane in lanes {
                let name = format!("{lane}ab-00-{commit:06}");
                let (data, index) = (format!("data/{name}.parquet"), format!("index/{name}.puffin"));
                store.store.put(&store.key(&data), source.data.clone().into()).await.unwrap();
                let sidecar = source.index.clone().unwrap();
                store.store.put(&store.key(&index), sidecar.clone().into()).await.unwrap();
                let file = DataFile {
                    path: store.url_for(&data),
                    size: source.data.len() as u64,
                    rows: source.file.rows,
                    min_ts_ns: source.file.min_ts_ns,
                    max_ts_ns: source.file.max_ts_ns,
                    sorted: true,
                    day: None,
                    stats: None,
                    index: Some(IndexFile { path: store.url_for(&index), size: sidecar.len() as u64, tail: crate::index::index_tail(&sidecar) }),
                    index_blob: None,
                };
                table.append(&[file], None).await.unwrap();
            }
            sizes.push(source.data.len() as u64);
        }
        (dir, store, table, sizes)
    }

    /// Of each row group of a directory: the words whose positions it
    /// stores on their own, with their length before compression.
    fn positions_listed(directory: &Directory) -> Vec<Vec<(Vec<u8>, u64)>> {
        let own = |group: &Group| -> Vec<(Vec<u8>, u64)> {
            let listed = group.own.iter().flatten().filter_map(|term| match &term.entry.positions {
                Some(PositionsPlace::Own { raw_len, .. }) => Some((term.term.to_vec(), u64::from(*raw_len))),
                _ => None,
            });
            listed.collect()
        };
        directory.groups.iter().map(own).collect()
    }

    /// What a merge reckons of one word's positions from its sources'
    /// directories is never less than the index it makes holds of that
    /// word, and more by fewer than 512 bytes for each row group that does
    /// not list the word: held to the merged index itself, for indexes of
    /// words drawn by chance, written as a worker writes them. And the
    /// word it names past a bound, with the bytes, is the one that a plain
    /// adding up of every listed length finds, whatever the bound.
    #[test]
    fn what_a_merged_index_holds_of_one_word_is_within_what_its_sources_directories_say() {
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        let large = u64::from(index::SEG3_LARGE_BYTES);
        let (mut unlike, mut short) = (0, 0);
        for case in 0..24 {
            // Three to five sources of a few hundred to a few thousand rows,
            // in row groups of two thousand: forty words, some in most rows
            // and some in few, and which are which differs by the source.
            let mut sources: Vec<(Vec<u8>, u64)> = Vec::new();
            for _ in 0..3 + next() % 3 {
                let (rows, turn) = (300 + next() % 5000, next() % 40);
                let mut bodies = Vec::with_capacity(rows as usize);
                for _ in 0..rows {
                    let mut body = String::new();
                    for _ in 0..1 + next() % 24 {
                        let word = (next() % 40).min(next() % 40);
                        body.push_str(&format!("w{:02} ", (word + turn) % 40));
                    }
                    bodies.push(body);
                }
                let blob = index::seg4_index(&StringArray::from(bodies), 2000, index::SEG3_BLOCK_BYTES).unwrap();
                sources.push((index::puffin_file(SEG4_BLOB_TYPE, 10, &blob, None, &[]).unwrap(), rows));
            }
            let heads: Vec<Head<'_>> = sources.iter().map(|(file, rows)| Head::of_file("s", file, *rows).unwrap()).collect();
            // The plain way: every length a row group lists, added up by
            // word, with how many row groups list the word; and the longest
            // of each row group together.
            let mut said: BTreeMap<Vec<u8>, (u64, u64)> = BTreeMap::new();
            let (mut groups, mut longest) = (0u64, 0u64);
            for head in &heads {
                for group in positions_listed(&head.directory) {
                    groups += 1;
                    longest += group.iter().map(|(_, bytes)| *bytes).max().unwrap_or(0);
                    for (word, bytes) in group {
                        let of = said.entry(word).or_default();
                        *of = (of.0 + bytes, of.1 + 1);
                    }
                }
            }
            // The index a merge makes of them is one row group, and lists
            // what it holds of each such word.
            let indexes: Vec<(&[u8], u64)> = sources.iter().map(|(file, rows)| (file.as_slice(), *rows)).collect();
            let (blob, _) = merge_indexes(&indexes).unwrap();
            let trailer = Trailer::parse(&blob).unwrap();
            let merged = Directory::parse(&blob[trailer.dir_offset as usize..(trailer.dir_offset + trailer.dir_len) as usize], &trailer).unwrap();
            let held: BTreeMap<Vec<u8>, u64> = match positions_listed(&merged).as_slice() {
                [group] => group.iter().cloned().collect(),
                other => panic!("case {case}: a merged index of {} row groups", other.len()),
            };
            assert!(said.keys().all(|word| held.contains_key(word)), "case {case}: a word a source stores on its own is not stored so in the merged index");
            for (word, &bytes) in &held {
                let (listed, by) = said.get(word).copied().unwrap_or((0, 0));
                assert!(listed <= bytes && bytes - listed <= (groups - by) * (large - 1), "case {case}: {:?} has {bytes} bytes, {listed} of them listed by {by} of {groups} row groups", String::from_utf8_lossy(word));
                assert!(bytes <= listed + groups * large);
                short += usize::from(bytes > listed);
            }
            // The largest sum, of the first such word in byte order, and
            // what the row groups may hold of it unlisted.
            let (word, most_listed) = said.iter().fold((Vec::new(), 0u64), |best, (word, &(bytes, _))| if bytes > best.1 { (word.clone(), bytes) } else { best });
            assert!(most_listed > 0, "case {case}: no word of these sources is stored on its own");
            let (word, reckoned) = (String::from_utf8(word).unwrap(), most_listed + groups * large);
            unlike += usize::from(longest > most_listed);
            for most in [0, most_listed, reckoned - 1, reckoned, reckoned + 1, longest + groups * large - 1, longest + groups * large, next() % (2 * reckoned)] {
                let wanted = (reckoned > most).then(|| (word.clone(), reckoned));
                assert_eq!(past_positions(heads.iter().map(|head| &head.directory), most), wanted, "case {case}, within {most}");
            }
        }
        // Words that some row groups list and some do not were among them,
        // and sources whose longest words are not all one word, where the
        // longest of each row group together say more than any word has.
        assert!(unlike > 0 && short > 0, "{unlike} {short}");

        // Of two words alike it names the first in byte order, in whatever
        // order it comes to them.
        let alike = [index_of_claims(100, &[("m", 1_000_000_000), ("n", 2_000_000_000)]), index_of_claims(100, &[("m", 2_000_000_000), ("n", 1_000_000_000)])];
        let heads: Vec<Head<'_>> = alike.iter().map(|file| Head::of_file("s", file, 100).unwrap()).collect();
        for _ in 0..40 {
            assert_eq!(past_positions(heads.iter().map(|head| &head.directory), 2_500_000_000), Some(("m".to_string(), 3_000_000_000 + 2 * large)));
        }
    }

    /// The bytes a table's merges are held to after a refusal: the part of
    /// the refused merge's that the word's positions fit in, less an
    /// eighth; fewer than the merge's own; a byte at the least; nothing
    /// where the merge's bytes are not known.
    #[test]
    fn the_bound_a_refusal_reckons_is_within_its_merge_and_never_nothing() {
        let past = |positions: u64, bytes: u64| PastPositions { word: "n".to_string(), positions, sources: 2, bytes };
        // Twice what an index holds: half the bytes, less an eighth of that.
        assert_eq!(past(2 * POSITIONS_MOST, 16_000).bound(), Some(7000));
        // A byte past it, of eight gibibytes: two bytes short of them, less an eighth.
        assert_eq!(past(POSITIONS_MOST + 1, 8 << 30).bound(), Some(((8u64 << 30) - 2) - ((8u64 << 30) - 2) / 8));
        assert_eq!(past(2 * POSITIONS_MOST, 0).bound(), None);
        // Never nothing, and no number too large for it.
        assert_eq!(past(u64::MAX, 2).bound(), Some(1));
        assert_eq!(past(u64::MAX, 1).bound(), Some(1));
        assert_eq!(past(u64::MAX, u64::MAX).bound(), Some(POSITIONS_MOST - POSITIONS_MOST / 8));
        assert!(past(POSITIONS_MOST + 1, u64::MAX).bound().is_some_and(|bound| bound < u64::MAX - u64::MAX / 9));
        let mut state = 0x2545_f491_4f6c_dd1du64;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        for _ in 0..200_000 {
            let (bytes, positions) = (2 + next() % (1 << (1 + next() % 50)), POSITIONS_MOST + 1 + next() % (1 << (1 + next() % 40)));
            let bound = past(positions, bytes).bound().unwrap();
            assert!((1..bytes).contains(&bound), "{bound} of {bytes} bytes and {positions}");
            // A merge of so many bytes that holds the word as this one did
            // has seven eighths of what an index holds of it, or less.
            let (bound, bytes, positions, most) = (u128::from(bound), u128::from(bytes), u128::from(positions), u128::from(POSITIONS_MOST));
            assert!(bound == 1 || 8 * bound * positions <= 7 * bytes * most + 7 * positions, "{bound} of {bytes} bytes and {positions}");
        }
    }

    /// A merge whose index would hold more of one word's positions than an
    /// index holds is refused before its work on each road: of sources in
    /// the store with nothing sent, whether their indexes are read whole or
    /// by their ends, and of sources at hand before their rows are put
    /// together. What it says is the word, what the sources' directories
    /// reckon for it, and what the sources come to. Where a merge comes to
    /// gather the word without having looked, it is refused there in the
    /// same words. One that fits is made, on each road.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_merge_past_what_an_index_holds_of_one_word_is_refused_before_its_work() {
        const CLAIMED: u32 = 1_500_000_000;
        let (store, sent) = crate::sink::tests::Sent::over(u64::MAX);
        let mut sources: Vec<Source> = (0..4).map(|i| source_claiming(i * 10_000, 3000, CLAIMED)).collect();
        for (i, source) in sources.iter_mut().enumerate() {
            let (data, index) = (format!("data/s{i}.parquet"), format!("index/s{i}.puffin"));
            store.store.put(&store.key(&data), source.data.clone().into()).await.unwrap();
            let sidecar = source.index.clone().unwrap();
            store.store.put(&store.key(&index), sidecar.clone().into()).await.unwrap();
            source.file.path = store.url_for(&data);
            source.file.index = Some(IndexFile { path: store.url_for(&index), size: sidecar.len() as u64, tail: crate::index::index_tail(&sidecar) });
        }
        let of = |sources: &[Source], kept: bool| -> Vec<MergeSource> { sources.iter().map(|s| MergeSource { file: s.file.clone(), kept: kept.then(|| (s.data.clone(), s.index.clone())) }).collect() };
        let bytes: u64 = sources.iter().map(|s| s.file.size).sum();
        let listed = 4 * u64::from(CLAIMED);
        let wanted = PastPositions { word: "n".to_string(), positions: listed + 4 * u64::from(index::SEG3_LARGE_BYTES), sources: 4, bytes };
        let by_its_end = Streaming { whole_index_bytes: 0, ..Streaming::default() };
        for how in [Streaming::default(), by_its_end] {
            let refused = merge_streamed(&store, of(&sources, false), Shape::Otel, true, 4, &how).await.err().expect("a refusal");
            // No upload was begun, and the store holds what it held.
            assert_eq!((sent.counted(), store.store.list(None).count().await), ((0, 0, 0), 8), "{refused:#}");
            assert_eq!(refused.downcast_ref::<PastPositions>(), Some(&wanted), "{refused:#}");
        }
        let refused = merge_files(&store, of(&sources, true), Shape::Otel, true, 4).await.err().expect("a refusal");
        assert_eq!((sent.counted(), store.store.list(None).count().await), ((0, 0, 0), 8), "{refused:#}");
        assert_eq!(refused.downcast_ref::<PastPositions>(), Some(&wanted), "{refused:#}");
        assert_eq!(wanted.to_string(), format!("the positions of one term take more than four gigabytes: \"n\" would have 6000002048 bytes of them in the index of one file, which holds 4294967295 of one word (a merge of 4 files of {bytes} bytes stored)"));

        // Sources at hand whose rows cannot be read are refused for their
        // indexes all the same: the rows had not been come to. Two of them
        // are within the bound, and fail for their rows.
        let unread: Vec<Source> = sources.iter().map(|s| Source { file: s.file.clone(), data: Bytes::from_static(b"no rows"), index: s.index.clone() }).collect();
        let refused = build(&unread, Shape::Otel).err().expect("a refusal");
        assert_eq!(refused.downcast_ref::<PastPositions>(), Some(&wanted), "{refused:#}");
        assert!(build(&unread[..2], Shape::Otel).is_err_and(|err| err.downcast_ref::<PastPositions>().is_none()));

        // Gathered without having looked: what the sources hold, nothing
        // reckoned for what their row groups may hold unlisted, and nothing
        // of the merge's files, so no bound either.
        let indexes: Vec<(&[u8], u64)> = sources.iter().map(|s| (s.index.as_deref().unwrap(), s.file.rows)).collect();
        let refused = merge_indexes(&indexes).err().expect("a refusal");
        let gathered = PastPositions { word: "n".to_string(), positions: listed, sources: 0, bytes: 0 };
        assert_eq!(refused.downcast_ref::<PastPositions>(), Some(&gathered), "{refused:#}");
        assert_eq!(refused.to_string(), "the positions of one term take more than four gigabytes: \"n\" would have 6000000000 bytes of them in the index of one file, which holds 4294967295 of one word");
        assert_eq!(gathered.bound(), None);

        // What `siglake merge` ends with: what to give it, which is the
        // bound when it is taken as the setting is; and nothing more where
        // no bound was reckoned, or the failure is another.
        let ended = format!("{:#}", with_bound(anyhow::Error::new(wanted.clone())));
        let bound = wanted.bound().unwrap();
        assert!(ended.starts_with("a merge was refused, and nothing was put in the table by it. Run this again with `--max-file-gib ") && ended.contains(&format!("` ({bound} bytes): ")) && ended.ends_with(&wanted.to_string()), "{ended}");
        // It does not say that the word's positions then fit: the figure
        // is a reckoning, and a second run may be refused under it.
        assert!(ended.contains(" bytes): the merged files then have sources of no more stored bytes than that. It is reckoned from this merge, by the part of the word's positions that an index holds and less an eighth, so a merge of files that carry more of the word for a stored byte is refused in its turn, with a lower figure to give: the positions of one term take more than four gigabytes"), "{ended}");
        let given: f64 = ended.split("`--max-file-gib ").nth(1).unwrap().split('`').next().unwrap().parse().unwrap();
        assert_eq!(Policy::bytes_of_gib(given), bound);
        assert_eq!(format!("{:#}", with_bound(anyhow::Error::new(gathered.clone()))), gathered.to_string());
        assert_eq!(format!("{:#}", with_bound(anyhow::anyhow!("the store is away"))), "the store is away");

        // Two of the sources fit, and are merged on each road: the index
        // says what the two said together.
        for (how, kept) in [(Some(Streaming::default()), false), (Some(by_its_end), false), (None, true)] {
            let merged = match how {
                Some(how) => merge_streamed(&store, of(&sources[..2], kept), Shape::Otel, true, 4, &how).await,
                None => merge_files(&store, of(&sources[..2], kept), Shape::Otel, true, 4).await,
            }
            .unwrap();
            assert_eq!(merged.file.rows, 6000);
            let index = fetch(&store, &merged.file.index.as_ref().expect("an index").path).await.unwrap();
            assert_eq!(positions_listed(&Head::of_file("s", &index, 6000).unwrap().directory), [vec![(b"n".to_vec(), 2 * u64::from(CLAIMED))]]);
        }
    }

    /// In a table: a merge refused for what one word's positions would come
    /// to is no failure and waits for nothing. The table's merges are held
    /// to fewer bytes by what the refusal reckoned, the plan that follows
    /// takes the same commits in parts, and the files those make, each of
    /// half the bound or more, are left as they are. A merger started anew
    /// knows nothing of the bound: it is refused once, before its work,
    /// finds the bound again and leaves the files alone. No file here is
    /// of a gibibyte, and the least a table is held to is a byte for these
    /// mergers, which each is seen to have taken.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_merge_refused_for_one_words_positions_is_made_in_parts() {
        use crate::merger::{LeastHere, MergeConfig, Merger};
        use std::sync::atomic::Ordering::Relaxed;
        const CLAIMED: u32 = 1_500_000_000;
        let _least = LeastHere::of(1);
        // Six commits of one file of four thousand rows, the old files'
        // target together: their indexes say nine gigabytes of one word.
        let (dir, store, mut table, sizes) = table_claiming(6, CLAIMED).await;
        let cfg = |max_file_bytes: u64| {
            let policy = Policy { target_rows: 4000, merge_factor: 2, max_merge_factor: 12, min_level_rows: 100, old_target_rows: 24_000, old_after_ns: -1, fold_late: false, max_file_bytes };
            MergeConfig { policy, jobs: 1, old_jobs: 1, fetches: 4, keep_bytes: 0, left_after: None, quiet: None, runtime: tokio::runtime::Handle::current(), fold: None }
        };
        let metrics = Arc::new(crate::metrics::Metrics::default());
        let said = |metrics: &crate::metrics::Metrics| {
            (
                metrics.merges_refused_for_positions.load(Relaxed),
                metrics.merge_failures.load(Relaxed),
                metrics.merges_waiting_after_failure.load(Relaxed),
                metrics.merge_tables_bound_for_positions.load(Relaxed),
                metrics.merge_bound_for_positions_bytes.load(Relaxed),
            )
        };
        let mut merger = Merger::new(cfg(128 << 30), store.clone(), Shape::Otel, false, metrics.clone(), None);
        assert_eq!(merger.least_for_positions, 1);
        merger.plan(&mut table).await;
        merger.drain_all(&mut table).await;
        // Refused: nothing is merged, nothing failed, nothing waits.
        let refused = PastPositions { word: "n".to_string(), positions: 6 * u64::from(CLAIMED) + 6 * u64::from(index::SEG3_LARGE_BYTES), sources: 6, bytes: sizes.iter().sum() };
        let bound = refused.bound().unwrap();
        // Two files are within the bound and three are not.
        assert!(2 * sizes.iter().max().unwrap() <= bound && 3 * sizes.iter().min().unwrap() > bound, "{sizes:?} within {bound}");
        assert_eq!((merger.bound_for_positions(), said(&metrics)), (Some(bound), (1, 0, 0, 1, bound)));
        let told = format!("a merge of old files is not made (6 files of 6 commits, 24000 rows, the first {}): {refused}. The merged files of this table have sources of {bound} stored bytes at the most from here on ({} until now), as `--merge-max-file-gib ", store.url_for("data/ab-00-000000.parquet"), 128u64 << 30);
        assert!(matches!(merger.told.as_slice(), [said] if said.starts_with(&told)), "{:?} for {told}", merger.told);
        let rows = |files: Vec<Arc<Vec<LiveFile>>>| {
            let mut rows: Vec<u64> = files.iter().flat_map(|files| files.iter().map(|f| f.rows)).collect();
            rows.sort();
            rows
        };
        assert_eq!(rows(table.list_files().await.unwrap()), [4000; 6]);
        // The plans that follow: the first four in twos, each run ended
        // before a third file would pass the bound. The last two are no
        // run that the bound ended, and are left as files short of the
        // target are.
        for _ in 0..6 {
            merger.plan(&mut table).await;
            merger.drain_all(&mut table).await;
        }
        assert_eq!(rows(table.list_files().await.unwrap()), [4000, 4000, 8000, 8000]);
        assert_eq!((said(&metrics), merger.told.len()), ((1, 0, 0, 1, bound), 1), "{:?}", merger.told);
        assert_eq!((metrics.old_merges.load(Relaxed), metrics.merges_bound_by_bytes.load(Relaxed)), (2, 2));
        let of_rows = |files: Vec<Arc<Vec<LiveFile>>>, rows: u64| -> Vec<(String, u64)> {
            let mut of: Vec<(String, u64)> = files.iter().flat_map(|files| files.iter().filter(|f| f.rows == rows).map(|f| (f.path.clone(), f.size))).collect();
            of.sort();
            of
        };
        let (made, left) = (of_rows(table.list_files().await.unwrap(), 8000), of_rows(table.list_files().await.unwrap(), 4000));
        assert!(made.iter().all(|&(_, size)| size <= bound && size >= bound / 2), "{made:?} within {bound}");

        // A merger started anew, with the bound it was given: what the
        // server says of its tables goes with the merger that is gone.
        drop(merger);
        assert_eq!(said(&metrics), (1, 0, 0, 0, 0));
        let mut merger = Merger::new(cfg(128 << 30), store.clone(), Shape::Otel, false, metrics.clone(), None);
        assert_eq!(merger.least_for_positions, 1);
        for _ in 0..6 {
            merger.plan(&mut table).await;
            merger.drain_all(&mut table).await;
        }
        // The four files left are each under half the old files' target
        // and the target together, and say nine gigabytes of the word:
        // refused once, before its work, and the bound is found again. The
        // two a merge made are each more than half of it, and no plan
        // takes them again; the other two are left as they were.
        let again = PastPositions { word: "n".to_string(), positions: 6 * u64::from(CLAIMED) + 4 * u64::from(index::SEG3_LARGE_BYTES), sources: 4, bytes: made.iter().chain(&left).map(|&(_, size)| size).sum() };
        let found = again.bound().unwrap();
        assert!(made.iter().all(|&(_, size)| size >= found / 2), "{made:?} within {found}");
        assert_eq!((merger.bound_for_positions(), said(&metrics), merger.told.len()), (Some(found), (2, 0, 0, 1, found), 1), "{:?}", merger.told);
        assert!(merger.told[0].contains(&again.to_string()), "{:?}", merger.told);
        assert_eq!((of_rows(table.list_files().await.unwrap(), 8000), of_rows(table.list_files().await.unwrap(), 4000)), (made.clone(), left.clone()));
        assert_eq!((rows(table.list_files().await.unwrap()), metrics.old_merges.load(Relaxed)), (vec![4000, 4000, 8000, 8000], 2));

        // One given no bound takes the first it reckons.
        drop(merger);
        let mut merger = Merger::new(cfg(0), store.clone(), Shape::Otel, false, metrics.clone(), None);
        assert_eq!(merger.least_for_positions, 1);
        for _ in 0..3 {
            merger.plan(&mut table).await;
            merger.drain_all(&mut table).await;
        }
        assert_eq!((merger.bound_for_positions(), said(&metrics), merger.told.len()), (Some(found), (3, 0, 0, 1, found), 1), "{:?}", merger.told);
        assert!(merger.told[0].contains("stored bytes at the most from here on (no bound until now)"), "{:?}", merger.told);
        drop(merger);
        std::fs::remove_dir_all(&dir).ok();
    }

    /// Merges begun together and refused for one word's positions: the
    /// refusal settled first lowers the table's bound, and the other, of a
    /// merge planned before the bound stood where it does, is no failure
    /// either. It is counted with the refusals, says in a line of its own
    /// that it was planned before, and waits for nothing: the plan that
    /// follows takes the commits of both in parts.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn merges_begun_together_and_refused_for_one_words_positions_are_no_failures() {
        use crate::merger::{LeastHere, MergeConfig, Merger, Scope};
        use std::sync::atomic::Ordering::Relaxed;
        const CLAIMED: u32 = 1_500_000_000;
        let _least = LeastHere::of(1);
        // Six commits of rows that came on time and six of late rows, of
        // the same files: two merges of old files, begun together as a
        // compactor told two at once begins them, of the same bytes and
        // the same word. Whichever is settled second reckons what the
        // first did, and lowers nothing.
        let (dir, store, mut table, sizes) = table_claiming_in(&["", "late-"], 6, CLAIMED).await;
        let policy = Policy { target_rows: 4000, merge_factor: 2, max_merge_factor: 12, min_level_rows: 100, old_target_rows: 24_000, old_after_ns: -1, fold_late: false, max_file_bytes: 128 << 30 };
        let cfg = MergeConfig { policy, jobs: 1, old_jobs: 2, fetches: 4, keep_bytes: 0, left_after: None, quiet: None, runtime: tokio::runtime::Handle::current(), fold: None };
        let metrics = Arc::new(crate::metrics::Metrics::default());
        let said = |metrics: &crate::metrics::Metrics| {
            (
                metrics.merges_refused_for_positions.load(Relaxed),
                metrics.merge_failures.load(Relaxed),
                metrics.merges_waiting_after_failure.load(Relaxed),
                metrics.merge_tables_bound_for_positions.load(Relaxed),
                metrics.merge_bound_for_positions_bytes.load(Relaxed),
            )
        };
        let mut merger = Merger::new(cfg, store.clone(), Shape::Otel, false, metrics.clone(), None);
        assert_eq!(merger.least_for_positions, 1);
        merger.take(Scope::All, u64::MAX);
        merger.keeps(true);
        merger.plan(&mut table).await;
        assert_eq!(metrics.old_merges_in_flight.load(Relaxed), 2);
        merger.drain_all(&mut table).await;
        let refused = PastPositions { word: "n".to_string(), positions: 6 * u64::from(CLAIMED) + 6 * u64::from(index::SEG3_LARGE_BYTES), sources: 6, bytes: sizes.iter().sum() };
        let bound = refused.bound().unwrap();
        assert_eq!((merger.bound_for_positions(), said(&metrics)), (Some(bound), (2, 0, 0, 1, bound)), "{:?}", merger.told);
        let lowers = format!("{refused}. The merged files of this table have sources of {bound} stored bytes at the most from here on ({} until now), as `--merge-max-file-gib ", 128u64 << 30);
        let before = format!("{refused}. It was planned before the merged files of this table were held to sources of {bound} stored bytes at the most, and its commits are planned again within that");
        assert!(matches!(merger.told.as_slice(), [first, second] if first.contains(&lowers) && second.starts_with("a merge of old files is not made (6 files of 6 commits, 24000 rows, the first ") && second.ends_with(&before)), "{:?}", merger.told);
        assert!(merger.told.iter().all(|said| !said.contains("failed")), "{:?}", merger.told);
        let rows = |files: Vec<Arc<Vec<LiveFile>>>| {
            let mut rows: Vec<u64> = files.iter().flat_map(|files| files.iter().map(|f| f.rows)).collect();
            rows.sort();
            rows
        };
        assert_eq!(rows(table.list_files().await.unwrap()), [4000; 12]);
        // Neither waits: the plan that follows begins their parts.
        merger.plan(&mut table).await;
        assert!(!merger.idle());
        merger.drain_all(&mut table).await;
        for _ in 0..6 {
            merger.plan(&mut table).await;
            merger.drain_all(&mut table).await;
        }
        assert_eq!(rows(table.list_files().await.unwrap()), [4000, 4000, 4000, 4000, 8000, 8000, 8000, 8000]);
        assert_eq!((said(&metrics), merger.told.len()), ((2, 0, 0, 1, bound), 2), "{:?}", merger.told);
        assert_eq!((metrics.old_merges.load(Relaxed), metrics.merges_bound_by_bytes.load(Relaxed)), (4, 4));
        drop(merger);
        std::fs::remove_dir_all(&dir).ok();
    }

    /// The least a table is held to for one word's positions, as it is
    /// released, in a table. These files are far under a gibibyte: the
    /// refusal lowers the bound to that and no further, the plan that
    /// follows takes the same commits as they were, and that merge,
    /// refused again before its work, has failed as any other. It is
    /// counted with the failures, said to have failed, and waits to be
    /// tried again; the files are as they were.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_merge_refused_within_the_least_a_table_is_held_to_has_failed() {
        use crate::merger::{MergeConfig, Merger, POSITIONS_BOUND_LEAST};
        use std::sync::atomic::Ordering::Relaxed;
        const CLAIMED: u32 = 1_500_000_000;
        let (dir, store, mut table, sizes) = table_claiming(6, CLAIMED).await;
        let policy = Policy { target_rows: 4000, merge_factor: 2, max_merge_factor: 12, min_level_rows: 100, old_target_rows: 24_000, old_after_ns: -1, fold_late: false, max_file_bytes: 128 << 30 };
        let cfg = MergeConfig { policy, jobs: 1, old_jobs: 1, fetches: 4, keep_bytes: 0, left_after: None, quiet: None, runtime: tokio::runtime::Handle::current(), fold: None };
        let metrics = Arc::new(crate::metrics::Metrics::default());
        let said = |metrics: &crate::metrics::Metrics| {
            (
                metrics.merges_refused_for_positions.load(Relaxed),
                metrics.merge_failures.load(Relaxed),
                metrics.merges_waiting_after_failure.load(Relaxed),
                metrics.merge_tables_bound_for_positions.load(Relaxed),
                metrics.merge_bound_for_positions_bytes.load(Relaxed),
            )
        };
        let mut merger = Merger::new(cfg, store.clone(), Shape::Otel, false, metrics.clone(), None);
        assert_eq!(merger.least_for_positions, POSITIONS_BOUND_LEAST);
        merger.plan(&mut table).await;
        merger.drain_all(&mut table).await;
        let refused = PastPositions { word: "n".to_string(), positions: 6 * u64::from(CLAIMED) + 6 * u64::from(index::SEG3_LARGE_BYTES), sources: 6, bytes: sizes.iter().sum() };
        let reckoned = refused.bound().unwrap();
        assert!(reckoned < POSITIONS_BOUND_LEAST && refused.bytes < POSITIONS_BOUND_LEAST);
        assert_eq!((merger.bound_for_positions(), said(&metrics)), (Some(POSITIONS_BOUND_LEAST), (1, 0, 0, 1, POSITIONS_BOUND_LEAST)), "{:?}", merger.told);
        let least = format!("{refused}. The merged files of this table have sources of 1073741824 stored bytes at the most from here on (137438953472 until now), as `--merge-max-file-gib 1` would hold them, and these commits are planned again within that. That is the least a table is held to for this, where {reckoned} were reckoned: a merge refused within it has failed, as any other that fails. A file of half as much or more is left as it is, for good once its commit is gathered.");
        assert!(matches!(merger.told.as_slice(), [said] if said.contains(&least)), "{:?}", merger.told);
        // Planned again as it was, and refused again before its work.
        merger.plan(&mut table).await;
        merger.drain_all(&mut table).await;
        // It waits 20 ms here, which may be over by now: it is counted
        // as waiting only while it waits.
        let (refusals, failures, waiting, tables, bytes) = said(&metrics);
        assert_eq!((merger.bound_for_positions(), refusals, failures, tables, bytes), (Some(POSITIONS_BOUND_LEAST), 1, 1, 1, POSITIONS_BOUND_LEAST), "{:?}", merger.told);
        assert!(waiting == 1 || (waiting == 0 && merger.waits().is_zero()), "{waiting} waiting, {:?}", merger.waits());
        // The line that says so ends with what was reckoned for the merge,
        // as it is given by hand.
        let reckons = format!("{refused}. `--merge-max-file-gib {}` ({reckoned} bytes) was reckoned for this merge, under the least a table's bound is lowered to by itself: given that or less by hand, these commits are planned within it, and a file of half as much or more is left as it is", reckoned as f64 / (1u64 << 30) as f64);
        assert!(matches!(merger.told.as_slice(), [_, failed] if failed.starts_with("a merge of old files failed, for the first time, and is tried again in ") && failed.ends_with(&reckons)), "{:?}", merger.told);
        let files: Vec<u64> = table.list_files().await.unwrap().iter().flat_map(|files| files.iter().map(|f| f.rows)).collect();
        assert_eq!((files, metrics.old_merges.load(Relaxed)), (vec![4000; 6], 0));
        drop(merger);
        std::fs::remove_dir_all(&dir).ok();
    }

    /// An index of every row, or none: where one of a merge's sources has
    /// no index, none is read and none is made, as it was before a merge
    /// looked at its sources' directories first. So a source whose index
    /// does not read fails no such merge, ahead of the source without one
    /// or behind it, at hand or in the store. Where every source has an
    /// index, one that does not read fails the merge.
    ///
    /// At hand that is the whole of it. In the store it is the directory
    /// that is not read: each source's index is opened before the merge
    /// asks whether every source has one, whole where it is of 4 MiB or
    /// less, as this one of 28 bytes is, and else by its end, which is
    /// parsed there. A large index whose end does not read fails the
    /// merge at its opening, with or without a source that has none, as
    /// it always has.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_merge_reads_no_index_where_a_source_has_none() {
        /// The two files in the store under `name`, with these indexes.
        async fn placed(store: &Store, name: &str, made: &[Source], indexes: [Option<Bytes>; 2]) -> Vec<Source> {
            let mut sources = Vec::new();
            for (i, (source, index)) in made.iter().zip(indexes).enumerate() {
                let (data, at) = (format!("data/{name}{i}.parquet"), format!("index/{name}{i}.puffin"));
                store.store.put(&store.key(&data), source.data.clone().into()).await.unwrap();
                let mut file = source.file.clone();
                file.path = store.url_for(&data);
                file.index = None;
                if let Some(index) = &index {
                    store.store.put(&store.key(&at), index.clone().into()).await.unwrap();
                    file.index = Some(IndexFile { path: store.url_for(&at), size: index.len() as u64, tail: 0 });
                }
                sources.push(Source { file, data: source.data.clone(), index });
            }
            sources
        }
        let (store, _) = crate::sink::tests::Sent::over(u64::MAX);
        let unread = Bytes::from_static(b"this is no index of any rows");
        let made: Vec<Source> = (0..2).map(|i| source(&batch(i * 10_000, 3000), "time-buckets,group-counts,seg3,positions")).collect();
        let own = |i: usize| made[i].index.clone();
        assert!(own(0).is_some() && own(1).is_some());
        let of = |sources: &[Source], kept: bool| -> Vec<MergeSource> { sources.iter().map(|s| MergeSource { file: s.file.clone(), kept: kept.then(|| (s.data.clone(), s.index.clone())) }).collect() };
        for (name, indexes) in [("ahead", [Some(unread.clone()), None]), ("behind", [None, Some(unread.clone())])] {
            let sources = placed(&store, name, &made, indexes).await;
            // At hand.
            let built = build(&sources, Shape::Otel).unwrap_or_else(|err| panic!("{name} at hand: {err:#}"));
            assert_eq!((built.metadata.file_metadata().num_rows(), built.index.is_none()), (6000, true), "{name}");
            let merged = merge_files(&store, of(&sources, true), Shape::Otel, true, 4).await.unwrap_or_else(|err| panic!("{name} at hand: {err:#}"));
            assert_eq!((merged.file.rows, merged.file.index.is_none(), merged.from_memory), (6000, true, 2), "{name}");
            // In the store.
            let merged = merge_streamed(&store, of(&sources, false), Shape::Otel, true, 4, &Streaming::default()).await.unwrap_or_else(|err| panic!("{name} in the store: {err:#}"));
            assert_eq!((merged.file.rows, merged.file.index.is_none(), merged.from_memory), (6000, true, 0), "{name}");
        }
        // Every source has one, and one of them does not read.
        for (name, indexes) in [("first", [Some(unread.clone()), own(1)]), ("second", [own(0), Some(unread.clone())])] {
            let sources = placed(&store, name, &made, indexes).await;
            assert!(build(&sources, Shape::Otel).is_err(), "{name}");
            assert!(merge_streamed(&store, of(&sources, false), Shape::Otel, true, 4, &Streaming::default()).await.is_err(), "{name}");
        }
        // And with their own, the merged file has one.
        let sources = placed(&store, "own", &made, [own(0), own(1)]).await;
        assert!(build(&sources, Shape::Otel).unwrap().index.is_some());
        let merged = merge_streamed(&store, of(&sources, false), Shape::Otel, true, 4, &Streaming::default()).await.unwrap();
        assert_eq!((merged.file.rows, merged.file.index.is_some()), (6000, true));
    }

    /// `siglake merge` holds nothing from one run to the next: a merge of
    /// its refused for one word's positions ends it with what to give it,
    /// and nothing of that merge is in the table. Given that, it puts the
    /// same files together in parts.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_command_refused_for_one_words_positions_says_what_to_give_it() {
        const CLAIMED: u32 = 1_500_000_000;
        let (dir, store, table, sizes) = table_claiming(4, CLAIMED).await;
        let args = |max_file_gib: f64| MergeArgs {
            table: format!("file://{}", dir.display()).parse().unwrap(),
            region: "us-west-2".to_string(),
            shape: Shape::Otel,
            partition: Partition::None,
            target_rows: 4000,
            merge_factor: 2,
            max_merge_factor: 12,
            min_level_rows: 100,
            old_target_rows: 16_000,
            old_after_secs: -1.0,
            max_file_gib,
            no_leftovers: false,
            jobs: 1,
            fetches: 4,
            no_column_stats: false,
            dry_run: false,
            threads: None,
        };
        let version = table.version();
        let refused = merge_table(store.clone(), &args(128.0)).await.err().expect("a refusal");
        let past = PastPositions { word: "n".to_string(), positions: 4 * u64::from(CLAIMED) + 4 * u64::from(index::SEG3_LARGE_BYTES), sources: 4, bytes: sizes.iter().sum() };
        assert_eq!(refused.downcast_ref::<PastPositions>(), Some(&past), "{refused:#}");
        let ended = format!("{refused:#}");
        assert!(ended.starts_with("a merge was refused, and nothing was put in the table by it. Run this again with `--max-file-gib ") && ended.ends_with(&past.to_string()), "{ended}");
        let mut seen = Table::open(store.clone(), TableOptions::default()).await.unwrap().expect("the table");
        assert_eq!((seen.version(), seen.list_files().await.unwrap().iter().map(|files| files.len()).sum::<usize>()), (version, 4));
        // With what it said to give.
        let given: f64 = ended.split("`--max-file-gib ").nth(1).unwrap().split('`').next().unwrap().parse().unwrap();
        let report = merge_table(store.clone(), &args(given)).await.unwrap();
        assert_eq!((report["files_before"].as_u64(), report["files"].as_u64(), report["rows"].as_u64()), (Some(4), Some(2), Some(16_000)), "{report}");
        let mut seen = Table::open(store.clone(), TableOptions::default()).await.unwrap().expect("the table");
        let listed = seen.list_files().await.unwrap();
        let merged: Vec<u64> = listed.iter().flat_map(|files| files.iter().map(|f| f.rows)).collect();
        assert_eq!(merged, [8000, 8000]);
        // And what the table says of each is what the file says of itself.
        for file in listed.iter().flat_map(|files| files.iter()) {
            assert!(crate::iceberg::is_so(&store, file, None).await.unwrap(), "{file:?}");
        }
        std::fs::remove_dir_all(&dir).ok();
    }

    /// The index of `heads` as the heap makes it and as the walk of every
    /// row group makes it, however many row groups there are: the same
    /// bytes and as many terms of both, or the same refusal.
    fn by_heap_and_by_walk(heads: &[Head<'_>], carried_bytes: u64) -> Result<(Vec<u8>, u64), String> {
        let made = |walked: bool| -> Result<(Vec<u8>, u64)> {
            let positions = with_positions(heads)?;
            let mut builder = Seg3Builder::new(total_rows(heads)?, positions)?;
            let (segments, in_store) = segments_of(heads)?;
            match walked {
                true => terms_by_walk(segments, in_store, positions, &mut builder, carried_bytes)?,
                false => terms_by_heap(segments, in_store, positions, &mut builder, carried_bytes)?,
            }
            builder.finish()
        };
        match (made(false), made(true)) {
            (Ok(heap), Ok(walk)) => {
                assert!(heap == walk, "the heap made {} bytes of {} terms and the walk {} of {}", heap.0.len(), heap.1, walk.0.len(), walk.1);
                Ok(heap)
            }
            (Err(heap), Err(walk)) => {
                assert_eq!(format!("{heap:#}"), format!("{walk:#}"));
                Err(format!("{heap:#}"))
            }
            (heap, walk) => panic!("the heap: {:?}; the walk: {:?}", heap.map(|made| made.1).map_err(|err| format!("{err:#}")), walk.map(|made| made.1).map_err(|err| format!("{err:#}"))),
        }
    }

    /// Made-up rows of source `source` of a merge: a word that every row
    /// of every source holds, words of some rows of every source, a word
    /// of this source alone and one of each row alone, a word of every
    /// third row of some sources, and in one row of eleven a word many
    /// times over, whose positions a row group then stores on their own.
    /// And words longer than sixteen letters that begin alike, of one
    /// length and of several, with the word of sixteen letters they begin
    /// with and the one of fifteen, each in some sources and some hundreds
    /// of rows and not in others: a heap tells terms apart by their first
    /// sixteen bytes and their length where those say it. And a word of
    /// one source in three, never the first, that comes in the terms'
    /// order right after two that every hundred rows hold: where most row
    /// groups hold term after term a heap looks at every row group, and
    /// the least term is then one that the first of them is not at.
    fn rows_of_words(source: usize, rows: usize) -> Vec<String> {
        const TAILS: [&str; 7] = ["a", "b", "ab", "ba", "zzz", "", "l"];
        (0..rows)
            .map(|row| {
                let mixed = (source * 7919 + row * 104_729) % 1_000_003;
                let mut body = format!("every w{:02} w{:02} only{source:03} r{source:03}x{row:05}", (row + source) % 40, mixed % 23);
                if row % 5 == source % 5 {
                    body.push_str(&format!(" longlonglonglong{} longlonglonglonglong{}", TAILS[source % 7], TAILS[(source * 3 + row / 100) % 7]));
                    if source % 2 == 0 {
                        body.push_str(" longlonglonglon");
                    }
                }
                if row % 3 == 0 {
                    body.push_str(&format!(" third{}", source % 5));
                }
                if source % 3 == 1 && row % 7 == 0 {
                    body.push_str(" first");
                }
                if mixed % 11 == 0 {
                    body.push_str(&" again".repeat(90));
                }
                body
            })
            .collect()
    }

    /// An index file of those rows in row groups of `group_rows`: of the
    /// older layout (`kind` 2), of words without their positions (3), or
    /// with them (4).
    fn index_of_rows(bodies: Vec<String>, kind: u8, group_rows: usize) -> (Vec<u8>, u64) {
        let rows = bodies.len() as u64;
        let body = StringArray::from(bodies);
        let (blob, of) = match kind {
            2 => (index::seg2_index(&body, group_rows).unwrap(), SEG2_BLOB_TYPE),
            3 => (index::seg3_index(&body, group_rows, 1 << 9).unwrap(), SEG3_BLOB_TYPE),
            _ => (index::seg4_index(&body, group_rows, 1 << 9).unwrap(), SEG4_BLOB_TYPE),
        };
        (index::puffin_file(of, 10, &blob, None, &[]).unwrap(), rows)
    }

    /// The end of an index file as a merge has it of one in the store,
    /// whatever its layout: made here, where [`open_index`] reads an index
    /// of the older layout whole.
    fn end_in_store(store: &Store, name: &str, file: &[u8]) -> IndexAt {
        let (meta, blob) = index::puffin_blob(file).unwrap();
        let trailer = Trailer::parse(blob).unwrap();
        let directory = Bytes::copy_from_slice(&blob[trailer.dir_offset as usize..(trailer.dir_offset + trailer.dir_len) as usize]);
        let blob_at = meta["offset"].as_u64().unwrap();
        IndexAt::Store(Remote { key: store.key(name), meta, blob_at, trailer, directory, keys: None, keys_of: None })
    }

    /// The next term of a merge's index comes from a heap of the row
    /// groups, and the index is the one the walk of every row group for
    /// every term made, byte for byte: of one source and of many, of
    /// sources of one row group and of several, with positions and
    /// without, of the older layout, of sources with no terms among the
    /// others and alone, of sources that share no term, whatever length of
    /// positions is carried over as stored, and from the store, where the
    /// same bytes are asked of it in the same order: what is long of a
    /// term is asked of every row group that has it before any of it is
    /// waited for. What the walk refused before it took a term, sources
    /// with their positions and without and an index of the older layout
    /// in the store, the heap refuses in its words; what both refuse at a
    /// term is held in a test of its own.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_merge_takes_each_term_from_a_heap_and_makes_the_index_a_walk_of_every_row_group_made() {
        // Fewer than eight row groups are walked for every term, as they
        // always were; eight or more are taken from the heap.
        assert_eq!((HEAP_FROM, walked(0), walked(7), walked(8), walked(usize::MAX)), (8, true, true, false, false));
        let none = |rows: usize| vec![String::new(); rows];
        let apart = |source: usize| (0..40).map(|row| format!("apart{source}x{row} apart{source}")).collect::<Vec<String>>();
        // Seventy sources of three row groups each are 210 row groups, and
        // the places of those at a term are kept as bits, 64 to a word.
        let many = |kind: u8| (0..70).map(|source| index_of_rows(rows_of_words(source, 300 - source), kind, 100)).collect::<Vec<_>>();
        // Row groups of 5,000 rows: a word of every row, or of every
        // third, then has its rows stored on their own too.
        let long = |kind: u8| (0..3).map(|source| index_of_rows(rows_of_words(source, 6000), kind, 5000)).collect::<Vec<_>>();
        let cases: Vec<(&str, Vec<(Vec<u8>, u64)>)> = vec![
            ("one source of one row group", vec![index_of_rows(rows_of_words(0, 300), 4, 1 << 20)]),
            ("one source of three row groups", vec![index_of_rows(rows_of_words(0, 300), 4, 100)]),
            ("two sources", vec![index_of_rows(rows_of_words(0, 300), 4, 1 << 20), index_of_rows(rows_of_words(1, 200), 4, 1 << 20)]),
            ("seventy sources of three row groups", many(4)),
            ("seventy sources without positions", many(3)),
            ("three sources of the older layout", (0..3).map(|source| index_of_rows(rows_of_words(source, 300), 2, 100)).collect()),
            ("three sources of long row groups", long(4)),
            ("three sources of long row groups without positions", long(3)),
            ("sources with no terms among others", vec![index_of_rows(none(50), 4, 20), index_of_rows(rows_of_words(1, 150), 4, 100), index_of_rows(none(1), 4, 20), index_of_rows(rows_of_words(3, 90), 4, 100), index_of_rows(none(70), 4, 20)]),
            ("sources with no terms alone", vec![index_of_rows(none(50), 4, 20), index_of_rows(none(3), 4, 20)]),
            ("sources that share no term", (0..9).map(|source| index_of_rows(apart(source), 4, 15)).collect()),
        ];
        let mut wholes: Vec<(Vec<u8>, u64)> = Vec::new();
        for (name, files) in &cases {
            let heads: Vec<Head<'_>> = files.iter().map(|(file, rows)| Head::of_file("s", file, *rows).unwrap()).collect();
            let whole = by_heap_and_by_walk(&heads, CARRIED_POSITIONS_BYTES).unwrap_or_else(|err| panic!("{name}: {err}"));
            for carried_bytes in [0, u64::MAX] {
                let made = by_heap_and_by_walk(&heads, carried_bytes).unwrap_or_else(|err| panic!("{name}: {err}"));
                assert_eq!(made.1, whole.1, "{name}, carrying positions of {carried_bytes} bytes or more");
            }
            // The product's own road, which walks where the row groups
            // are few and takes the heap's otherwise, makes the same.
            assert!(merge_heads(&heads, CARRIED_POSITIONS_BYTES).unwrap() == whole, "{name}");
            wholes.push(whole);
        }
        // Seventy sources hold a word of each of their rows at the least,
        // and rows without words make an index of no term.
        assert!(wholes[3].1 > 18_000 && wholes[9].1 == 0, "{} terms of seventy sources, {} of rows without words", wholes[3].1, wholes[9].1);
        // Sources with their positions and without make no index, by
        // either way.
        let mixed = [index_of_rows(rows_of_words(0, 50), 4, 100), index_of_rows(rows_of_words(1, 50), 3, 100)];
        let heads: Vec<Head<'_>> = mixed.iter().map(|(file, rows)| Head::of_file("s", file, *rows).unwrap()).collect();
        assert_eq!(by_heap_and_by_walk(&heads, CARRIED_POSITIONS_BYTES), Err("indexes with and without positions cannot be merged".to_string()));

        // From the store, in steps of a few bytes and of some thousands.
        let dir = std::env::temp_dir().join(format!("siglake-merge-heap-{}", uuid::Uuid::now_v7().simple()));
        let spec: SinkSpec = format!("file://{}", dir.display()).parse().unwrap();
        let store = Store::open(&spec, "us-west-2").unwrap().unwrap();
        let mut from_store: Vec<(&str, Vec<(IndexFile, u64)>, (Vec<u8>, u64))> = Vec::new();
        for case in [3, 4, 6, 7, 8] {
            let (name, files) = &cases[case];
            let (mut listed, mut in_store) = (Vec::new(), 0);
            for (i, (file, rows)) in files.iter().enumerate() {
                let key = format!("index/c{case}s{i}.puffin");
                store.store.put(&store.key(&key), file.clone().into()).await.unwrap();
                let file = IndexFile { path: store.url_for(&key), size: file.len() as u64, tail: crate::index::index_tail(file) };
                // An index with no terms may be read whole; the others are not.
                in_store += usize::from(matches!(open_index(&store, &file, 0).await.unwrap(), IndexAt::Store(_)));
                listed.push((file, *rows));
            }
            assert!(in_store >= 2 && (case == 8 || in_store == files.len()), "{name}: {in_store} of {} in the store", files.len());
            from_store.push((*name, listed, wholes[case].clone()));
        }
        // The older layout is merged whole: its end in the store is
        // refused, by the heap as by the walk.
        let (old, old_rows) = &cases[5].1[0];
        let mut old_end = end_in_store(&store, "index/old.puffin", old);
        let (of_store, runtime) = (store.clone(), tokio::runtime::Handle::current());
        let old_rows = *old_rows;
        tokio::task::spawn_blocking(move || {
            for (name, listed, whole) in &from_store {
                for step in [(1, 300), (4 << 10, 16 << 10)] {
                    let by = |walked: bool| {
                        // A merge lets the end of a file go as it reads the directory in it, so each has its own.
                        let mut ends: Vec<(IndexAt, u64)> = listed.iter().map(|(file, rows)| (runtime.block_on(open_index(&of_store, file, 0)).unwrap(), *rows)).collect();
                        ASKED_HERE.set(Some(Vec::new()));
                        let heads = ends.iter_mut().map(|(end, rows)| Head::of(&"".into(), end, *rows, &of_store, &runtime, step)).collect::<Result<Vec<_>>>().unwrap();
                        let positions = with_positions(&heads).unwrap();
                        let mut builder = Seg3Builder::new(total_rows(&heads).unwrap(), positions).unwrap();
                        let (segments, in_store) = segments_of(&heads).unwrap();
                        assert!(in_store, "{name}");
                        match walked {
                            true => terms_by_walk(segments, in_store, positions, &mut builder, CARRIED_POSITIONS_BYTES).unwrap(),
                            false => terms_by_heap(segments, in_store, positions, &mut builder, CARRIED_POSITIONS_BYTES).unwrap(),
                        }
                        (builder.finish().unwrap(), ASKED_HERE.take().unwrap())
                    };
                    let ((heap, heap_asked), (walk, walk_asked)) = (by(false), by(true));
                    assert!(heap == walk && heap == *whole, "{name} from the store in steps of {step:?}");
                    assert!(!heap_asked.is_empty() && heap_asked == walk_asked, "{name} in steps of {step:?}: the heap asked the store {} times and the walk {}, and not the same of it in the same order", heap_asked.len(), walk_asked.len());
                }
            }
            let heads = vec![Head::of(&"".into(), &mut old_end, old_rows, &of_store, &runtime, (1, 300)).unwrap()];
            let refused = by_heap_and_by_walk(&heads, CARRIED_POSITIONS_BYTES).unwrap_err();
            assert!(refused.starts_with("an index of version ") && refused.ends_with(" is merged whole"), "{refused}");
        })
        .await
        .unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// An index file of one row group of `rows` rows, without positions,
    /// that holds each of `terms`, given in the order of their bytes, in
    /// every one of its rows. An index is told its terms here: no text
    /// makes the value of a column or an attribute, which begin with a
    /// byte no word has and the name of their column or map, nor a term
    /// that ends in zero bytes, nor one of bytes of 0xff.
    fn index_of_terms(rows: u32, terms: &[&[u8]]) -> (Vec<u8>, u64) {
        assert!(terms.windows(2).all(|pair| pair[0] < pair[1]), "terms in the order of their bytes, each once");
        let mut builder = Seg3Builder::new(rows, false).unwrap();
        // Every row, as the differences between them.
        let postings: Vec<u8> = (0..rows).map(|row| u8::from(row > 0)).collect();
        for term in terms {
            builder.term(term, rows, &postings, None).unwrap();
        }
        let (blob, made) = builder.finish().unwrap();
        assert_eq!(made, terms.len() as u64);
        (index::puffin_file(SEG3_BLOB_TYPE, 10, &blob, None, &[]).unwrap(), u64::from(rows))
    }

    /// The terms of an index a merge made, each with its rows, as one walk
    /// of its one row group reads them.
    fn held_in(blob: &[u8]) -> Vec<(Vec<u8>, Vec<u32>)> {
        let trailer = Trailer::parse(blob).unwrap();
        let directory = Directory::parse(&blob[trailer.dir_offset as usize..(trailer.dir_offset + trailer.dir_len) as usize], &trailer).unwrap();
        assert_eq!(directory.groups.len(), 1);
        let mut segment = Segment { named: "", from: Reads::Whole(blob), version: directory.version, group: &directory.groups[0], base: 0, next_block: 0, block: 0, terms: None, shared: None, shared_positions: None, entry: None };
        segment.advance().unwrap();
        let mut held = Vec::new();
        while let Some(term) = segment.term().map(<[u8]>::to_vec) {
            let mut rows = Vec::new();
            segment.rows(|row| rows.push(row)).unwrap();
            held.push((term, rows));
            segment.advance().unwrap();
        }
        held
    }

    /// The road a heap takes over `heads`: each term as it is taken,
    /// whether it was found by a look at every row group, and the places
    /// of the row groups it was found in; and whether the heap was in
    /// order when no term was left. The heap's loop without what it
    /// gathers and builds.
    fn road_of(heads: &[Head<'_>]) -> (Vec<(Vec<u8>, bool, Vec<usize>)>, bool) {
        let (mut segments, _) = segments_of(heads).unwrap();
        let mut by_term = ByTerm::of(&segments);
        let (mut term, mut road) = (Vec::new(), Vec::new());
        while by_term.least(&segments, &mut term) {
            road.push((term.clone(), by_term.walking, by_term.those.clone()));
            for &place in &by_term.those {
                segments[place].advance().unwrap();
            }
            by_term.settle(&segments);
        }
        (road, !by_term.walking)
    }

    /// Sources of one row group each, given as their rows and their
    /// terms, which each holds in every one of its rows, merged by the
    /// heap, by the walk and by the product's own road: one index, and it
    /// holds every term once, in the order of the bytes, with the rows of
    /// each source that holds it, the sources' rows one after another.
    /// Each term is found in the row groups that hold it, in their order.
    /// Returns the road the heap took ([`road_of`]).
    fn merged_of_terms(name: &str, sources: &[(u32, Vec<&[u8]>)]) -> (Vec<(Vec<u8>, bool, Vec<usize>)>, bool) {
        let files: Vec<(Vec<u8>, u64)> = sources.iter().map(|(rows, terms)| index_of_terms(*rows, terms)).collect();
        let heads: Vec<Head<'_>> = files.iter().map(|(file, rows)| Head::of_file("s", file, *rows).unwrap()).collect();
        let whole = by_heap_and_by_walk(&heads, CARRIED_POSITIONS_BYTES).unwrap_or_else(|err| panic!("{name}: {err}"));
        assert!(merge_heads(&heads, CARRIED_POSITIONS_BYTES).unwrap() == whole, "{name}");
        let mut held: BTreeMap<Vec<u8>, Vec<u32>> = BTreeMap::new();
        let mut base = 0u32;
        for (rows, terms) in sources {
            for term in terms {
                held.entry(term.to_vec()).or_default().extend(base..base + rows);
            }
            base += rows;
        }
        assert_eq!(held_in(&whole.0), held.into_iter().collect::<Vec<_>>(), "{name}");
        let (road, in_order) = road_of(&heads);
        assert_eq!(road.len() as u64, whole.1, "{name}");
        for (term, _, those) in &road {
            let hold: Vec<usize> = sources.iter().enumerate().filter(|(_, (_, terms))| terms.contains(&term.as_slice())).map(|(place, _)| place).collect();
            assert_eq!(*those, hold, "{name}: the row groups that hold {term:?}");
        }
        (road, in_order)
    }

    /// A heap tells the terms two row groups are at apart by a number
    /// kept for each, a term's first sixteen bytes and its length, and
    /// reads the terms only where both are longer than that and begin
    /// alike ([`number_of`]). Held to the order of the bytes for terms as
    /// an index has them and no text makes: the empty term; terms under
    /// sixteen bytes that are alike but for zero bytes at their end, as
    /// the name of a column's values and the same with a zero byte after
    /// it, which their lengths alone put in order; a term of sixteen
    /// bytes and the same gone on in zero bytes; sixteen bytes of 0xff,
    /// whose number is the one a row group past its last term has but for
    /// the length, and seventeen; and the attributes of a map, which
    /// begin with sixteen bytes or more of its name, so that no number
    /// tells one of them from another and every look at two of them reads
    /// both. For each two of them and a row group with no term, whether
    /// one comes before the other and whether they are one; and the merge
    /// of row groups that hold them, by the heap in order and by its look
    /// at every row group, is the walk's and holds each term once with
    /// its rows.
    #[test]
    fn a_heap_puts_terms_that_no_text_makes_in_the_order_of_their_bytes() {
        let name = index::field_prefix("scope_name");
        let attribute = index::attribute_term("log_attributes", b"k", b"v");
        let (begun, sixteen) = (attribute[..16].to_vec(), b"sixteen letters.".to_vec());
        assert_eq!((name.len(), begun.last(), attribute.len(), sixteen.len()), (12, Some(&0), 19, 16));
        // An attribute begins with the byte of one, its map's name and a
        // zero byte, and no map an index knows of has a name of fewer
        // than fourteen letters.
        assert!(index::KNOWN_ATTRIBUTE_COLUMNS.iter().all(|map| index::attribute_term(map, b"", b"").len() >= 16 + 1) && index::KNOWN_ATTRIBUTE_COLUMNS.contains(&"log_attributes"));
        let after = |begin: &[u8], rest: &[u8]| [begin, rest].concat();
        let terms: Vec<Vec<u8>> = vec![
            vec![],
            vec![0],
            vec![0, 0],
            name.clone(),
            after(&name, &[0]),
            after(&name, &[0; 4]),
            after(&name, &[0; 5]),
            after(&name, &[0; 6]),
            after(&name, b"a"),
            begun.clone(),
            after(&begun, &[0]),
            index::attribute_term("log_attributes", b"k", b""),
            attribute.clone(),
            index::attribute_term("log_attributes", b"k", b"w"),
            index::attribute_term("log_attributes", b"l", b""),
            b"a".to_vec(),
            b"a\0".to_vec(),
            sixteen.clone(),
            after(&sixteen, &[0]),
            vec![0xff; 15],
            vec![0xff; 16],
            vec![0xff; 17],
        ];
        assert!(terms.windows(2).all(|pair| pair[0] < pair[1]) && terms.len() == 22);

        // One row group at each term, one at no term, and one more at a
        // term another is at.
        let mut alone: Vec<(u32, Vec<&[u8]>)> = terms.iter().map(|term| (1, vec![term.as_slice()])).collect();
        alone.push((1, vec![]));
        alone.push((1, vec![terms[4].as_slice()]));
        let files: Vec<(Vec<u8>, u64)> = alone.iter().map(|(rows, terms)| index_of_terms(*rows, terms)).collect();
        let heads: Vec<Head<'_>> = files.iter().map(|(file, rows)| Head::of_file("s", file, *rows).unwrap()).collect();
        let (segments, _) = segments_of(&heads).unwrap();
        let by_term = ByTerm::of(&segments);
        let at: Vec<Option<&[u8]>> = segments.iter().map(|segment| segment.term()).collect();
        assert_eq!(at, alone.iter().map(|(_, terms)| terms.first().copied()).collect::<Vec<_>>());
        for a in 0..at.len() {
            for b in 0..at.len() {
                let before = match (at[a], at[b]) {
                    (Some(a), Some(b)) => a < b,
                    (a, b) => a.is_some() && b.is_none(),
                };
                assert_eq!(by_term.before(&segments, a, b), before, "{:?} before {:?}", at[a], at[b]);
                if at[a].is_some() || at[b].is_some() {
                    assert_eq!(by_term.same(&segments, a, b), at[a] == at[b], "{:?} and {:?} one term", at[a], at[b]);
                }
            }
        }
        // What the numbers are: a term under sixteen bytes filled up with
        // zero bytes and told by its length, a row group past its last
        // term like sixteen bytes of 0xff but for the length, and of the
        // attributes of one map none told from another.
        assert_eq!(by_term.numbers[..3], [(0, 0), (0, 1), (0, 2)]);
        assert_eq!((by_term.numbers[20], by_term.numbers[21], by_term.numbers[22]), ((u128::MAX, 16), (u128::MAX, 17), (u128::MAX, u32::MAX)));
        assert!(by_term.numbers[9..15].windows(2).all(|pair| pair[0].0 == pair[1].0) && by_term.numbers[9].1 == 16 && by_term.numbers[10..15].iter().all(|number| number.1 > 16));

        // Merged from the heap in order: nine row groups that hold three
        // or four of every nine terms, no two terms next to each other in
        // one of them but where it holds a ninth of its own; a row group
        // with no term; and one that holds them all.
        let spread: Vec<(u32, Vec<&[u8]>)> = (0..9)
            .map(|source| (2, terms.iter().enumerate().filter(|(i, _)| (i + source) % 3 == 0 || i % 9 == source).map(|(_, term)| term.as_slice()).collect()))
            .chain([(3, vec![]), (1, terms.iter().map(Vec::as_slice).collect())])
            .collect();
        let (road, in_order) = merged_of_terms("terms spread over nine row groups", &spread);
        assert!(road.iter().all(|(_, walked, _)| !walked) && in_order, "{road:?}");
        // And by the look at every row group, which reads each term whole:
        // nine row groups that hold them all.
        let dense: Vec<(u32, Vec<&[u8]>)> = (0..9).map(|_| (1, terms.iter().map(Vec::as_slice).collect())).collect();
        let (road, in_order) = merged_of_terms("every term in each of nine row groups", &dense);
        assert!(road.iter().enumerate().all(|(i, (_, walked, _))| *walked == (i >= 2)) && !in_order, "{road:?}");
    }

    /// When a heap looks at every row group for its next term, as its
    /// words say ([`ByTerm`]): once three in four or more of the row
    /// groups that are not past their last term have held two terms on
    /// end, and until a term comes that fewer of them hold. Held to the
    /// road it takes over row groups of one-letter terms, a term found by
    /// such a look written as a capital, and to the index, which is the
    /// walk's and holds every term with its rows.
    ///
    /// Row groups that held terms come past their last during such a
    /// look, the heap is then put in order whole with them in it, and
    /// terms are taken from it again, twice over. A merge ends with the
    /// heap in order, its last term in two row groups of eight. Seven row
    /// groups of one term and an eighth of twenty-six are looked at,
    /// all eight, for twenty-four of those terms, which one of them
    /// holds: the seven are past their last term and are not counted. And
    /// the product's own road makes the same index of exactly seven row
    /// groups, which it walks, and of exactly eight, which it takes from
    /// the heap, in as many sources or in two.
    #[test]
    fn a_heap_looks_at_every_row_group_only_while_most_with_terms_left_hold_each_term() {
        let road_over = |name: &str, row_groups: &[&'static str]| -> (String, bool) {
            let sources: Vec<(u32, Vec<&[u8]>)> = row_groups.iter().map(|terms| (2, terms.as_bytes().chunks(1).collect())).collect();
            let (road, in_order) = merged_of_terms(name, &sources);
            (road.iter().map(|(term, walked, _)| if *walked { term[0].to_ascii_uppercase() as char } else { term[0] as char }).collect(), in_order)
        };
        // All eight hold a, b and c, and the first ends there; d and e are
        // one row group's each; seven hold g, h and i, and three of them
        // end there; j is one row group's, which ends; the three left hold
        // k and l, two of them m and one n.
        let ending = ["abc", "abcdghi", "abcefghij", "abcfghiklm", "abcfghikl", "abcfghi", "abcfghi", "abcghiklmn"];
        assert_eq!(road_over("row groups that end while every one is looked at", &ending), ("abCDefghIJklMN".to_string(), false));
        // Six row groups of one term each, which end one after another,
        // and two that hold a term each and the last one together.
        assert_eq!(road_over("a merge that ends with the heap in order", &["xz", "yz", "b", "c", "d", "e", "f", "g"]), ("bcdefgxyz".to_string(), true));
        let one_left = ["a", "a", "a", "a", "a", "a", "a", "abcdefghijklmnopqrstuvwxyz"];
        assert_eq!(road_over("seven row groups of one term and an eighth of twenty-six", &one_left), ("abCDEFGHIJKLMNOPQRSTUVWXYZ".to_string(), false));

        // Exactly seven row groups and exactly eight, of words with their
        // positions.
        let of_sources = |sources: usize| (0..sources).map(|source| index_of_rows(rows_of_words(source, 60 + source), 4, 1 << 20)).collect::<Vec<_>>();
        let cases: [(&str, Vec<(Vec<u8>, u64)>, usize); 4] = [
            ("seven sources of one row group", of_sources(7), 7),
            ("eight sources of one row group", of_sources(8), 8),
            ("seven row groups of two sources", vec![index_of_rows(rows_of_words(0, 300), 4, 100), index_of_rows(rows_of_words(1, 400), 4, 100)], 7),
            ("eight row groups of two sources", vec![index_of_rows(rows_of_words(0, 400), 4, 100), index_of_rows(rows_of_words(1, 400), 4, 100)], 8),
        ];
        for (name, files, row_groups) in &cases {
            let heads: Vec<Head<'_>> = files.iter().map(|(file, rows)| Head::of_file("s", file, *rows).unwrap()).collect();
            assert_eq!((segments_of(&heads).unwrap().0.len(), walked(*row_groups)), (*row_groups, *row_groups == 7), "{name}");
            let whole = by_heap_and_by_walk(&heads, CARRIED_POSITIONS_BYTES).unwrap_or_else(|err| panic!("{name}: {err}"));
            assert!(merge_heads(&heads, CARRIED_POSITIONS_BYTES).unwrap() == whole && whole.1 > 400, "{name}: {} terms", whole.1);
        }
    }

    /// What a walk refuses at a term, a heap refuses at that term in the
    /// walk's words, and the product's own road with it: refusals from
    /// inside the loop that takes the terms, where the two roads have
    /// parted. More of one word's positions than an index holds of one
    /// word is refused where the word is gathered ([`Gathered::finish`]),
    /// with the word and the bytes: gathered from three row groups of
    /// nine, which the heap finds in order after each row group's own
    /// word, and from all nine after two terms that all hold, which it
    /// finds by its look at every row group. And positions short enough
    /// to be opened that are not what their row group says of them.
    #[test]
    fn what_a_walk_refuses_at_a_term_a_heap_refuses_there_in_the_same_words() {
        const CLAIMED: u32 = 1_500_000_000;
        const ROWS: u32 = 4;
        let own: Vec<String> = (0..9).map(|source| format!("b{source}")).collect();
        let refused = |name: &str, files: &[Vec<u8>], word: &str, by_look: bool| -> String {
            let heads: Vec<Head<'_>> = files.iter().map(|file| Head::of_file("s", file, u64::from(ROWS)).unwrap()).collect();
            // The road to the word, which nothing is gathered on.
            let (road, _) = road_of(&heads);
            assert_eq!(road.iter().find(|(term, ..)| term.as_slice() == word.as_bytes()).map(|(_, walked, _)| *walked), Some(by_look), "{name}");
            let said = by_heap_and_by_walk(&heads, CARRIED_POSITIONS_BYTES).expect_err(name);
            let product = merge_heads(&heads, CARRIED_POSITIONS_BYTES).err().map(|err| format!("{err:#}"));
            assert_eq!(product.as_deref(), Some(said.as_str()), "{name}");
            said
        };
        let past = |positions: u64| PastPositions { word: "n".to_string(), positions, sources: 0, bytes: 0 }.to_string();
        let few: Vec<Vec<u8>> = (0..9)
            .map(|source| {
                let mut claims = vec![(own[source].as_str(), ROWS)];
                if [2, 5, 7].contains(&source) {
                    claims.push(("n", CLAIMED));
                }
                claims.push(("z", ROWS));
                index_of_claims(ROWS, &claims)
            })
            .collect();
        assert_eq!(refused("a word past what an index holds, of three row groups in nine", &few, "n", false), past(3 * u64::from(CLAIMED)));
        let all: Vec<Vec<u8>> = (0..9).map(|_| index_of_claims(ROWS, &[("a", ROWS), ("b", ROWS), ("n", CLAIMED), ("z", ROWS)])).collect();
        assert_eq!(refused("a word past what an index holds, of every row group", &all, "n", true), past(9 * u64::from(CLAIMED)));
        // The sixth says of the word's positions a byte more than it holds.
        let other: Vec<Vec<u8>> = (0..9)
            .map(|source| {
                let mut claims = vec![(own[source].as_str(), ROWS)];
                if source == 1 || source == 6 {
                    claims.push(("m", ROWS + u32::from(source == 6)));
                }
                index_of_claims(ROWS, &claims)
            })
            .collect();
        assert_eq!(refused("positions that are not what their row group says", &other, "m", false), "a term's positions do not match their checksum");
    }
}
