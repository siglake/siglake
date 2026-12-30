//! Upkeep: taking out of the store what the table no longer needs.
//!
//! Every commit leaves the version before it behind: its metadata, its file
//! list, its manifest list and aggregates and, when the commit put merged
//! files in the place of others, the files replaced and their indexes. A
//! reader that began on that version still reads them, so nothing is deleted
//! when it is replaced. A version is retired once another has stood in its
//! place for a grace period, as Quickwit deletes a split some time after
//! marking it for deletion: 32 minutes unless told otherwise.
//!
//! Retiring version N deletes what N names and N + 1 does not. Versions
//! follow one another, and a file that has left the table never returns, so
//! nothing later can name it. Versions are retired oldest first and a
//! version's own metadata goes after everything it named, so a run that is
//! cut short is picked up by the next from what the store holds: there is
//! no list of pending deletions to lose. A version whose snapshot the
//! table's metadata still names is kept whatever its age: the committer
//! takes old snapshots out of the metadata first, see
//! [`Table::keep_snapshots_for`] and [`Table::expire`].
//!
//! Files the table never named, a merge that failed after storing its files
//! or a commit attempt another writer beat, are found by listing the store.
//! One is deleted when no version names it and it is older than the oldest
//! version kept by a second, long grace period: a file is stored before the
//! commit that names it, and that long is allowed between the two.
//! Quickwit's is a day.
//!
//! What is deleted is what a version does not name, so a version that names
//! another file than it was written to name would have a live one deleted.
//! Nothing goes, then, before the newest version is held against the store:
//! every file it names is there, at the size it says, and named once
//! ([`Held`]). Whatever an older version says, nothing the newest names is
//! deleted. And a list of files is gone by only if it has a sum
//! ([`iceberg::version_refs`]).
//!
//! A table may also keep its rows for a time only. Quickwit's retention
//! policy marks a split for deletion once the end of its time range is that
//! long past, and the same rule is kept here: a commit's files leave the
//! table, in a snapshot of their own, once the newest row of every one of
//! them is older than the retention ([`drop_old`]). They leave the store as
//! any replaced file does, when the version that named them is retired.
//!
//! And a table lists each commit's files in a manifest of that commit's
//! own, which every later commit names again in its manifest list and
//! whose files it writes again in its file list: a table of 190,000 files
//! that no merge will touch again wrote 27 MiB of manifest list and twice
//! 4.5 MiB of file list at each commit. So the commits that no merge takes
//! again have their entries written once more into manifests of a thousand
//! files ([`gather`]), as Iceberg's own writers merge manifests at a
//! commit, and the file list names those where it held their files.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::atomic::Ordering::Relaxed;
use std::time::{Duration, Instant};

use anyhow::{bail, Result};
use clap::Args;
use futures_util::{stream, StreamExt};
use object_store::ObjectStoreExt;
use serde::Serialize;

use crate::batch::{Partition, Shape};
use crate::iceberg::{self, Line, LiveFile, ManifestRef, ManifestsRead, RefKind, Table, TableOptions, VersionRefs};
use crate::merge::Commit;
use crate::metrics::{unix_ms, Metrics};
use crate::sink::{SinkSpec, Store};

#[derive(Debug, Clone)]
pub struct UpkeepConfig {
    /// How long a version is kept after another has taken its place.
    pub keep: Duration,
    /// How often the store is looked over.
    pub interval: Duration,
    /// How much older than the oldest version kept a file no version names
    /// must be before it is deleted. `None`: such files are left.
    pub orphans_after: Option<Duration>,
    /// How long the table keeps a row, by the row's own time. `None`: until
    /// told otherwise.
    pub retention: Option<Duration>,
    /// Delete the files of another table that lie at the table's place too
    /// ([`iceberg::AnothersFiles`]): by hand alone.
    pub anothers: bool,
}

/// What a table let go of for being past its retention, or with `dry_run`
/// would have.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct Dropped {
    pub commits: u64,
    pub files: u64,
    pub rows: u64,
    pub bytes: u64,
}

/// Take out of the table every commit whose files all ended more than
/// `retention` ago, in one snapshot. A commit is dropped whole or not at
/// all: one file of it that still holds a row in time keeps the others. A
/// file that does not say when its rows are of is never dropped. The
/// manifests in `skip` are left for the next look: those a merge is reading.
///
/// A gathered manifest lists the files of many commits, each of which was
/// a commit's own before: of those, each file that ended that long ago
/// goes by itself, in a second snapshot that writes the manifest again
/// without it. `commits` counts each such manifest as one.
pub async fn drop_old(table: &mut Table, retention: Duration, skip: &HashSet<String>, dry_run: bool) -> Result<Dropped> {
    let cutoff_ns = (unix_ms() as i64).saturating_sub(retention.as_millis().min(i64::MAX as u128) as i64).saturating_mul(1_000_000);
    let past = move |f: &LiveFile| f.max_ts_ns > 0 && f.max_ts_ns < cutoff_ns;
    let listed = table.list_files().await?;
    let old: Vec<(ManifestRef, Vec<LiveFile>)> = table
        .manifests()
        .iter()
        .zip(&listed)
        .filter(|(manifest, files)| !iceberg::is_gathered(&manifest.path) && !skip.contains(&manifest.path) && !files.is_empty() && files.iter().all(past))
        .map(|(manifest, files)| (manifest.clone(), Vec::clone(files)))
        .collect();
    let mut within: Vec<(ManifestRef, Vec<LiveFile>)> = table
        .manifests()
        .iter()
        .zip(&listed)
        .filter(|(manifest, files)| iceberg::is_gathered(&manifest.path) && files.iter().any(past))
        .map(|(manifest, files)| (manifest.clone(), files.iter().filter(|f| past(f)).cloned().collect()))
        .collect();
    if !old.is_empty() && !dry_run {
        table.drop_files(&old).await?;
    }
    if !within.is_empty() && !dry_run {
        let sources: Vec<ManifestRef> = within.iter().map(|(manifest, _)| manifest.clone()).collect();
        table.regather(&sources, GATHER_FILES, &past).await?;
        // One that is damaged stays as it is, and its rows with it.
        within.retain(|(manifest, _)| !table.manifests().iter().any(|stays| stays.path == manifest.path));
    }
    let mut dropped = Dropped { commits: (old.len() + within.len()) as u64, ..Default::default() };
    for file in old.iter().chain(&within).flat_map(|(_, files)| files) {
        dropped.files += 1;
        dropped.rows += file.rows;
        dropped.bytes += file.size + file.index.as_ref().map_or(0, |index| index.size);
    }
    Ok(dropped)
}

/// The files a gathered manifest lists at the most. An entry is some four
/// kilobytes with what its file's footer says of thirty columns, so such a
/// manifest is a few megabytes, written when it is gathered and when a
/// file of it passes the table's retention.
pub const GATHER_FILES: usize = 1_000;
/// Settled commits are gathered once there are this many of them.
pub const GATHER_AT: usize = 100;
/// The commits one gathering takes at the most, the oldest first: their
/// manifests are read whole and held while it writes.
const GATHER_MOST: usize = 4_000;
/// The gatherings one look makes at the most: a table that comes to this
/// with a hundred thousand settled commits is through them in a few looks.
pub const GATHER_ROUNDS: usize = 8;

/// What a gathering did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct Gathered {
    /// The manifests whose entries were written again, and the files those
    /// list.
    pub manifests: u64,
    pub files: u64,
}

/// The table's commits: each manifest of its current snapshot with the
/// files it lists.
pub async fn commits_of(table: &mut Table) -> Result<Vec<Commit>> {
    let listed = table.list_files().await?;
    Ok(table.manifests().iter().cloned().zip(listed).collect())
}

/// List the files of the `settled` commits, which are among `commits` and
/// in the order of their rows' times, in gathered manifests of
/// [`GATHER_FILES`] each, in one snapshot that changes nothing else of the
/// table: see [`Table::regather`]. Nothing is done while there are fewer
/// than [`GATHER_AT`] of them.
///
/// The gathered manifest with the newest rows is written again with them
/// while it has room, so a table has one gathered manifest that is not
/// full and not one more for every gathering.
pub async fn gather(table: &mut Table, commits: &[Commit], mut settled: Vec<ManifestRef>) -> Result<Gathered> {
    if settled.len() < GATHER_AT {
        return Ok(Gathered::default());
    }
    settled.truncate(GATHER_MOST);
    let taken: HashSet<&str> = settled.iter().map(|manifest| manifest.path.as_str()).collect();
    let newest = commits.iter().filter(|(manifest, _)| iceberg::is_gathered(&manifest.path)).max_by_key(|(_, files)| files.iter().map(|f| f.max_ts_ns).max());
    let room = newest.filter(|(_, files)| files.len() < GATHER_FILES).map(|(manifest, _)| manifest.clone());
    table.regather(&[settled.clone(), room.into_iter().collect()].concat(), GATHER_FILES, &|_| false).await?;
    // One that is damaged stays as it is.
    let stay: HashSet<&str> = table.manifests().iter().map(|manifest| manifest.path.as_str()).collect();
    let gone = commits.iter().filter(|(manifest, _)| taken.contains(manifest.path.as_str()) && !stay.contains(manifest.path.as_str()));
    Ok(gone.fold(Gathered::default(), |sum, (_, files)| Gathered { manifests: sum.manifests + 1, files: sum.files + files.len() as u64 }))
}

/// What one look over the store did, or with `dry_run` would have done.
#[derive(Debug, Clone, Default, Serialize)]
pub struct Report {
    /// The oldest and newest versions in the store when the look began.
    pub oldest_version: u64,
    pub newest_version: u64,
    pub versions_retired: u64,
    /// Objects deleted with the versions retired, and the bytes of the data
    /// and index files among them.
    pub data_files: u64,
    pub index_files: u64,
    pub metadata_files: u64,
    pub bytes: u64,
    /// Objects no version named, deleted, and their bytes.
    pub orphans: u64,
    pub orphan_bytes: u64,
    /// Objects no version named that are not of a kind the table writes:
    /// left where they are.
    pub unknown: u64,
    pub failed_deletes: u64,
    /// Versions of a table kept by its own directory that are not of the
    /// table's line, under a gap in the versions' names or not the version
    /// the next was made from: left as they are, see [`retire`].
    #[serde(skip_serializing_if = "iceberg::is_zero")]
    pub versions_apart: u64,
    /// That files no version names were to be looked for and were not,
    /// versions lying apart: see [`run`].
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub orphans_not_looked_for: bool,
    /// Versions read whose list of files has no sum, as releases up to
    /// 1.0.2 wrote them: their manifests were read.
    #[serde(rename = "lists_without_a_sum", serialize_with = "how_many", skip_serializing_if = "BTreeSet::is_empty")]
    pub without_a_sum: BTreeSet<u64>,
    /// Files that a version retired says have left the table and that the
    /// newest names, or that are of another size than it says: left.
    #[serde(skip_serializing_if = "iceberg::is_zero")]
    pub files_in_doubt: u64,
    /// Versions retired whose manifest list was not in the store, see
    /// [`retire`]. They are among `versions_retired`.
    #[serde(skip_serializing_if = "iceberg::is_zero")]
    pub versions_without_a_list: u64,
}

fn how_many<S: serde::Serializer>(versions: &BTreeSet<u64>, to: S) -> std::result::Result<S::Ok, S::Error> {
    to.serialize_u64(versions.len() as u64)
}

/// Read a version by its list of files or its manifests
/// ([`iceberg::version_refs`]), and count it if its list has no sum.
async fn read_version(store: &Store, shape: Shape, version: u64, read: &mut ManifestsRead, report: &mut Report) -> Result<Option<VersionRefs>> {
    let refs = iceberg::version_refs_after(store, shape, version, true, read).await?;
    report.without_a_sum.extend(refs.as_ref().filter(|refs| refs.unsummed).map(|refs| refs.version));
    Ok(refs)
}

/// The table's newest version, borne out by the store, and what else the
/// store holds for the table: what a look deletes by.
struct Held {
    version: u64,
    /// Every object the newest version names.
    live: HashSet<String>,
    /// Every object it does not name: its size, and when it was stored.
    others: HashMap<String, (u64, i64)>,
}

impl Held {
    /// Read version `newest` and list the table's objects. An error says
    /// what the version names that is not there, is of another size than it
    /// says, or is named twice: the table is damaged, its version or its
    /// files, and nothing is to be deleted because such a version does not
    /// name it. `None` when the version has left the store meanwhile.
    ///
    /// The version is read before the store is listed, so what it names is
    /// in the listing, being stored before it, and a file of a commit under
    /// way is among the others.
    async fn of(store: &Store, shape: Shape, newest: u64, read: &mut ManifestsRead, report: &mut Report) -> Result<Option<Held>> {
        let Some(version) = read_version(store, shape, newest, read, report).await? else { return Ok(None) };
        let Some(named) = named_by(store, shape, &version, |_| true).await? else { return Ok(None) };
        let mut held = Held { version: newest, live: HashSet::new(), others: HashMap::new() };
        let root = store.prefix.trim_matches('/');
        for dir in ["data", "index", "metadata"] {
            let mut listed = store.store.list(Some(&store.key(dir)));
            while let Some(object) = listed.next().await {
                let object = match object {
                    Ok(object) => object,
                    // A table that has no such directory yet.
                    Err(object_store::Error::NotFound { .. }) => break,
                    Err(err) => return Err(err.into()),
                };
                let key = object.location.as_ref();
                let path = match root.is_empty() {
                    true => Some(key),
                    false => key.strip_prefix(root).and_then(|rest| rest.strip_prefix('/')),
                };
                if let Some(path) = path {
                    held.others.insert(path.to_string(), (object.size, object.last_modified.timestamp_millis()));
                }
            }
        }
        if !held.bears_out(store, &version, &named).await? {
            return Ok(None);
        }
        for path in version.objects.into_keys().chain(named.into_keys()) {
            held.others.remove(&path);
            held.live.insert(path);
        }
        Ok(Some(held))
    }

    /// Whether the store has every object that `version` names, `named` its
    /// files ([`named_by`]), at the size it says. An error says which it has
    /// not. `false` when the version itself has left the store: another
    /// keeper is at work on the table.
    async fn bears_out(&self, store: &Store, version: &VersionRefs, named: &HashMap<String, u64>) -> Result<bool> {
        let objects = version.objects.iter().filter(|(_, (kind, _))| *kind != RefKind::List).map(|(path, (_, size))| (path, *size));
        for (path, size) in objects.chain(named.iter().map(|(path, size)| (path, *size))) {
            let there = match self.others.get(path) {
                Some((there, _)) => Some(*there),
                None if self.live.contains(path) => continue,
                // One the listing leaves out is asked for by its name before it is said not to be there.
                None => match store.store.head(&store.key(path)).await {
                    Ok(object) => Some(object.size),
                    Err(object_store::Error::NotFound { .. }) => None,
                    Err(err) => return Err(err.into()),
                },
            };
            let wrong = match there {
                // Zero: the version does not say.
                Some(there) if size == 0 || there == size => continue,
                Some(there) => format!("of {size} bytes, which is {there} in the store"),
                None => "which is not in the store".to_string(),
            };
            if retired_meanwhile(store, version.version).await? {
                return Ok(false);
            }
            bail!("version {} of {} names {path}, {wrong}: the table is damaged, and nothing of it is deleted", version.version, store.url);
        }
        Ok(true)
    }

    /// Whether the manifest list of `version` is not in the store: the
    /// listing has it not, and asked for it by its name the store says that
    /// nothing is there. Any other answer is an error: a store that does not
    /// give it out, or does not answer, has not said that. A list that is in
    /// the listing is not asked for.
    async fn lacks_its_list(&self, store: &Store, version: &VersionRefs) -> Result<bool> {
        let Some(list) = version.manifest_list.as_ref().filter(|list| !self.others.contains_key(*list) && !self.live.contains(*list)) else { return Ok(false) };
        match store.store.head(&store.key(list)).await {
            Ok(_) => Ok(false),
            Err(object_store::Error::NotFound { .. }) => Ok(true),
            Err(err) => Err(err.into()),
        }
    }
}

/// Whether another keeper is taking `version` out of the store: it deletes
/// what the version names before the version, so a file that is gone is
/// given a few seconds to be one of those. Never the newest version: one
/// that is there while none after it is.
async fn retired_meanwhile(store: &Store, version: u64) -> Result<bool> {
    let there = async || iceberg::version_refs(store, Shape::Otel, version, false).await.map(|refs| refs.is_some());
    if !iceberg::has_version(store, version + 1).await? {
        // Or the keeper is past that one too.
        return Ok(!there().await?);
    }
    for wait in [0, 250, 500, 1000, 2000] {
        tokio::time::sleep(Duration::from_millis(wait)).await;
        if !there().await? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The files `version` names through those of its gathered manifests that
/// `which` says, and their sizes. An error when something it names could not
/// be read, or it names a file twice or one outside the table, which no
/// sound version does: what it does not name may then be a file it was written to name.
/// `None` when what could not be read is gone with the version, see [`retired_meanwhile`].
async fn named_by(store: &Store, shape: Shape, version: &VersionRefs, which: impl Fn(&str) -> bool) -> Result<Option<HashMap<String, u64>>> {
    if version.partial {
        if retired_meanwhile(store, version.version).await? {
            return Ok(None);
        }
        bail!("version {} of {} names objects that are not in the store", version.version, store.url);
    }
    let (mut named, mut wrong) = (HashMap::new(), version.wrong.clone());
    for manifest in version.gathered.iter().filter(|manifest| which(&manifest.path)) {
        let Some(files) = iceberg::gathered_refs(store, shape, manifest).await? else {
            if retired_meanwhile(store, version.version).await? {
                return Ok(None);
            }
            bail!("version {} of {} names {}, which is not in the store", version.version, store.url, manifest.path);
        };
        for (path, _, size) in files {
            if version.objects.contains_key(&path) || named.insert(path.clone(), size).is_some() {
                wrong.get_or_insert(format!("{path} twice"));
            }
        }
    }
    match wrong {
        None => Ok(Some(named)),
        Some(wrong) => bail!("version {} of {} names {wrong}: the table is damaged, and nothing of it is deleted", version.version, store.url),
    }
}

/// How long deletes the store refused wait before they are asked again,
/// each time. A store that says to slow down has by then been asked seven
/// times within a second or two, by its client; and what is left of a
/// version that cannot be deleted waits for the next look over the table,
/// ten minutes on. A compactor of 300 tables had 510 of its 1,799 looks
/// in an hour cut short so.
const DELETE_WAITS: [Duration; 4] = [Duration::from_secs(1), Duration::from_secs(2), Duration::from_secs(4), Duration::from_secs(8)];

/// How many objects are deleted before the catalog is asked again whether it
/// still names the look's line of versions: as many as one request to S3.
const DELETE_AT_ONCE: usize = 1_000;

/// Delete objects by their paths relative to the table. One that is already
/// gone counts as deleted. Returns how many could not be deleted, and an error
/// where the catalog has come to name another line of versions than `line`:
/// what this had still to delete is then left.
async fn delete(store: &Store, line: &mut Line, paths: Vec<String>) -> Result<u64> {
    let mut failed = 0;
    for paths in paths.chunks(DELETE_AT_ONCE) {
        failed += delete_waiting(store, line, paths.to_vec(), &DELETE_WAITS).await?;
    }
    Ok(failed)
}

/// [`delete`], asked again after each of `waits` while any is refused: for
/// all that the store has not said are deleted, since a refusal does not
/// always say of which, and one that is gone counts as deleted.
pub(crate) async fn delete_waiting(store: &Store, line: &mut Line, paths: Vec<String>, waits: &[Duration]) -> Result<u64> {
    if paths.is_empty() {
        return Ok(0);
    }
    let mut keys: Vec<object_store::path::Path> = paths.iter().map(|path| store.key(path)).collect();
    let mut waits = waits.iter();
    loop {
        line.goes_on(store).await?;
        let mut results = store.store.delete_stream(stream::iter(keys.clone().into_iter().map(Ok)).boxed());
        let (mut failed, mut last) = (0, None);
        // What the store says it deleted, and where it says nothing was:
        // a key, or a file's whole name that ends with one.
        let (mut deleted, mut absent) = (HashSet::new(), Vec::new());
        while let Some(result) = results.next().await {
            match result {
                Ok(key) => {
                    deleted.insert(key);
                }
                Err(object_store::Error::NotFound { path, .. }) => absent.push(path),
                Err(err) => {
                    failed += 1;
                    last = Some(err);
                }
            }
        }
        let Some(err) = last else { return Ok(0) };
        keys.retain(|key| !deleted.contains(key) && !absent.iter().any(|path| path.strip_suffix(key.as_ref()).is_some_and(|before| before.is_empty() || before.ends_with('/'))));
        match waits.next() {
            Some(wait) => tokio::time::sleep(*wait).await,
            None => {
                eprintln!("upkeep: a delete failed: {err:#}");
                return Ok(failed);
            }
        }
    }
}

/// The snapshots of the newest version that keep their versions in the
/// store. With `assume_expired`, those a commit made now would leave in the
/// metadata.
fn named(newest: &VersionRefs, cutoff_ms: i64, assume_expired: bool) -> HashSet<i64> {
    let snapshots = &newest.snapshots;
    (0..snapshots.len())
        .filter(|&i| !assume_expired || snapshots[i].0 == newest.snapshot_id || snapshots.get(i + 1).map_or(true, |next| next.1 >= cutoff_ms))
        .map(|i| snapshots[i].0)
        .collect()
}

/// Retire every version that another took the place of longer ago than
/// `keep`, oldest first, up to the first whose snapshot the table still
/// names.
///
/// In a table kept by its own directory the versions retired are those of
/// its line: the run of names that ends in the newest. A version under a
/// gap in the names is not of it. It was put at a name this had freed, by a
/// writer that stopped before it could take it away again, or by one from
/// before writers looked ([`iceberg::versions_apart`]). It is left as it is,
/// with what it alone names, and the retiring begins above it: begun at it,
/// the retiring would end at the gap every time, and no version of the
/// table would be retired again. So is one that has no gap above it and is
/// not the version the next was made from.
///
/// In a table kept in a catalog an old version may have no manifest list:
/// releases up to 1.0.4 deleted it where the writer of a merge, a drop or a
/// gathering took its own commit for another's. Such a version is gone past:
/// once the time of the next that has its list has come, its metadata goes
/// and that of the version before it, and nothing that either named. What
/// the version without a list named is not known, so what the one before it
/// named may be its own too: what no later version names of both is found by
/// the look for files no version names. That the table may still name its
/// snapshot holds nothing up, since nobody can read that.
///
/// Not so one that put rows in. The writer of those had no log, or was of
/// 1.0.0 or 1.0.1, which knew a commit by its snapshot alone, and put the
/// same files in the table a second time, which may have left it in between
/// and be named again by a version that is kept. Nor the newest, by which
/// all else is held.
pub async fn retire(store: &Store, shape: Shape, keep: Duration, dry_run: bool, report: &mut Report) -> Result<()> {
    retire_by(store, shape, keep, dry_run, report, &mut None, &mut Line::begun(store).await?).await
}

/// [`retire`], with what the table's newest version was found to name left
/// in `held` when that had to be asked.
async fn retire_by(store: &Store, shape: Shape, keep: Duration, dry_run: bool, report: &mut Report, held: &mut Option<Held>, line: &mut Line) -> Result<()> {
    let versions = iceberg::versions_to_the_newest(store).await?;
    let (Some(&oldest), Some(&newest)) = (versions.first(), versions.last()) else {
        // A catalog that has the table no longer. In its own directory a table has gone with its files.
        return if store.pointer.is_some() { Err(iceberg::no_table_at(store).await) } else { Ok(()) };
    };
    (report.oldest_version, report.newest_version) = (oldest, newest);
    let apart = if store.pointer.is_none() { iceberg::versions_apart(&versions) } else { 0 };
    report.versions_apart = apart as u64;
    if apart > 0 {
        eprintln!("upkeep: {apart} of the versions of {} lie under a gap in their names and are not of the table's line: they are left as they are", store.url);
    }
    let oldest = versions[apart];
    if oldest == newest {
        return Ok(());
    }
    let cutoff_ms = unix_ms() as i64 - keep.as_millis() as i64;
    let Some(current) = iceberg::version_refs(store, shape, newest, false).await? else { return Ok(()) };
    let named = named(&current, cutoff_ms, dry_run);
    let mut read = ManifestsRead::default();
    let Some(mut this) = read_version(store, shape, oldest, &mut read, report).await? else { return Ok(()) };
    // The versions between `this` and the next that have no manifest list.
    let mut unlisted: Vec<VersionRefs> = Vec::new();
    for before in oldest..newest {
        let Some(next) = read_version(store, shape, before + 1, &mut read, report).await? else { break };
        let version = this.version;
        // The next version says when the one it was made from was written
        // ([`VersionRefs::made_from_ms`]). One at this name that says another
        // time is not that one: it was put at a freed name right under the
        // line, or under another such. It is left as one under a gap is,
        // with what it alone names: its writer may be about to commit
        // those files once more. Two writers' clocks say less: where the
        // next names no time, one written after it is not its forerunner.
        let forerunner = next.made_from_ms.map_or(this.written_ms <= next.written_ms, |ms| ms == this.written_ms);
        if store.pointer.is_none() && !forerunner {
            eprintln!("upkeep: version {version} of {} is not the one that version {} was made from, and is not of the table's line: it is left as it is", store.url, next.version);
            report.versions_apart += 1;
            this = next;
            continue;
        }
        // `this` was superseded when `next` was written, or before.
        if next.written_ms >= cutoff_ms {
            break;
        }
        if this.snapshot_id != next.snapshot_id && named.contains(&this.snapshot_id) {
            break;
        }
        if held.is_none() {
            *held = Held::of(store, shape, newest, &mut read.clone(), report).await?;
        }
        let Some(held) = held.as_mut() else { break };
        // The newest version has its list, or `held` were not.
        if store.pointer.is_some() && held.lacks_its_list(store, &next).await? {
            if retired_meanwhile(store, next.version).await? {
                break;
            }
            if !next.exchanged {
                bail!("version {} of {} names objects that are not in the store, its manifest list among them, and is not gone past: it added {} rows, and their writer may have put the same files in the table a second time since", next.version, store.url, next.added_rows);
            }
            unlisted.push(next);
            continue;
        }
        // What the next version has in gathered manifests this one has
        // not: a file this version names by itself may be listed there
        // now, and a gathered manifest written again lists what it kept.
        let Some(moved) = named_by(store, shape, &next, |manifest| !this.gathers(manifest)).await? else { break };
        if !held.bears_out(store, &next, &moved).await? {
            break;
        }
        // And what this version has in gathered manifests the next has
        // not. One that is gone already, as after a look that was cut
        // short, leaves its files to the look for files no version names.
        // Nothing of either where one without a list was gone past.
        let mut named: Vec<(String, RefKind, u64)> = Vec::new();
        if unlisted.is_empty() {
            named.extend(this.objects.iter().map(|(path, (kind, size))| (path.clone(), *kind, *size)));
            for manifest in this.gathered.iter().filter(|manifest| !next.gathers(&manifest.path)) {
                named.extend(iceberg::gathered_refs(store, shape, manifest).await?.unwrap_or_default());
            }
        }
        let mut gone = Vec::new();
        for (path, kind, size) in named {
            if next.objects.contains_key(&path) || moved.contains_key(&path) {
                continue;
            }
            // A file that has left the table never returns, and is what the
            // version says it is: where not, the version is damaged, and
            // the file stays. If it is no version's, the look for files no
            // version names finds it.
            let there = held.others.get(&path).map(|(size, _)| *size);
            if held.live.contains(&path) || there.is_some_and(|there| size != 0 && there != size) {
                eprintln!("upkeep: version {version} of {} has {path}, which the newest version has too or which is not of the {size} bytes it says: the file is left", store.url);
                report.files_in_doubt += 1;
                continue;
            }
            match kind {
                RefKind::Data => (report.data_files, report.bytes) = (report.data_files + 1, report.bytes + size),
                RefKind::Index => (report.index_files, report.bytes) = (report.index_files + 1, report.bytes + size),
                RefKind::Metadata | RefKind::List => report.metadata_files += 1,
            }
            gone.push(path);
        }
        if !dry_run {
            for path in &gone {
                held.others.remove(path);
            }
            let failed = delete(store, line, gone).await?;
            if failed > 0 {
                report.failed_deletes += failed;
                bail!("{failed} objects of version {version} of {} could not be deleted", store.url);
            }
        }
        // Those gone past before the version itself, and from the last of
        // them down: a version whose next is gone is none of the table's, so
        // that, cut short, the next run finds none without a list to begin at.
        for old in unlisted.drain(..).rev() {
            let is = if dry_run { "would be" } else { "is" };
            eprintln!("upkeep: version {} of {} has no manifest list in the store: its metadata {is} taken away and that of version {version}, and nothing that either named {is} deleted with them", old.version, store.url);
            take_away(store, old.version, dry_run, held, line, report).await?;
            report.versions_without_a_list += 1;
        }
        take_away(store, version, dry_run, held, line, report).await?;
        this = next;
    }
    if report.versions_retired > 0 && !dry_run {
        iceberg::raise_hint(store, this.version).await?;
    }
    Ok(())
}

/// Delete what is a version's own, after what it named: its metadata before
/// its file list. Cut short before here, the next run finds the version
/// whole; cut short between the two, it finds no version.
async fn take_away(store: &Store, version: u64, dry_run: bool, held: &mut Held, line: &mut Line, report: &mut Report) -> Result<()> {
    if !dry_run {
        let (metadata, file_list) = iceberg::version_objects(store, version);
        for path in [&metadata, &file_list] {
            held.others.remove(path);
        }
        // The list goes with the metadata: the catalog was asked just before.
        let failed = delete(store, line, vec![metadata]).await? + delete(store, &mut Line::default(), vec![file_list]).await?;
        if failed > 0 {
            report.failed_deletes += failed;
            bail!("version {version} of {} could not be deleted", store.url);
        }
    }
    report.metadata_files += 2;
    report.versions_retired += 1;
    Ok(())
}

/// Whether an object no version names is one to delete, to keep, or (`None`)
/// not of a kind the table writes.
fn orphan(path: &str, oldest: u64) -> Option<bool> {
    let (dir, name) = path.split_once('/')?;
    let version = |suffix: &str| name.strip_prefix('v').and_then(|rest| rest.strip_suffix(suffix)).and_then(|n| n.parse::<u64>().ok());
    match dir {
        "data" if name.ends_with(".parquet") => Some(true),
        "index" if name.ends_with(".puffin") => Some(true),
        // The hint, and the newest file list under its fixed name.
        "metadata" if name == "version-hint.text" || path == iceberg::CURRENT_LIST => Some(false),
        // A version's metadata as a catalog has it named, too: an attempt
        // that lost its swap leaves one, and goes when its version is past.
        "metadata" => match version(".metadata.json").or_else(|| version(".files.json.zst")).or_else(|| crate::catalog::version_of(name)) {
            // A version in the store keeps its own two objects.
            Some(n) => Some(n < oldest),
            // Manifests and manifest lists, the lists of gathered
            // manifests' files, aggregates, gathered index files.
            None => (name.ends_with(".avro") || name.ends_with("-g0.files.json.zst") || (name.starts_with("agg-") && name.ends_with(".json")) || (name.starts_with("siglake-index-") && name.ends_with(".puffin")))
                .then_some(true),
        },
        _ => None,
    }
}

/// Delete the objects under the table's location that neither the oldest
/// nor the newest version in the store names and that are more than `older`
/// older than the oldest version, and than the present. Where either names
/// what the store does not bear out ([`Held`]), nothing is deleted.
///
/// That is every object no version names, as long as no file waits longer
/// than `older` between being stored and being committed: a file a version
/// in between names was committed after the oldest version, so it is not
/// that much older than it. The present bounds it as well because a
/// version bears the time of its writer's clock: one dated ahead of this
/// machine's would put the line past files stored a moment ago, which
/// still wait for their commit.
///
/// Another table's files are named by no version either. Where they lie at the
/// place of a table of a catalog, and nobody has said that it was to be made
/// over them, nothing is deleted, and that is the error. And so where the
/// catalog comes to name another line of versions while the look is under way.
pub async fn sweep(store: &Store, shape: Shape, older: Duration, dry_run: bool, report: &mut Report) -> Result<()> {
    sweep_by(store, shape, older, false, dry_run, report, None, &mut Line::begun(store).await?).await
}

/// [`sweep`], by what the retiring before it found of the newest version
/// and the store, if it had to ask.
#[allow(clippy::too_many_arguments)]
async fn sweep_by(store: &Store, shape: Shape, older: Duration, anothers: bool, dry_run: bool, report: &mut Report, held: Option<Held>, line: &mut Line) -> Result<()> {
    let versions = iceberg::versions_to_the_newest(store).await?;
    let (Some(&oldest), Some(&newest)) = (versions.first(), versions.last()) else { return Ok(()) };
    let mut read = ManifestsRead::default();
    let held = match held {
        Some(held) => held,
        None => match Held::of(store, shape, newest, &mut read, report).await? {
            Some(held) => held,
            None => return Ok(()),
        },
    };
    // The oldest, and the version that is the newest by now, where that is
    // not the one the look began with.
    let mut kept: HashSet<String> = HashSet::new();
    let mut horizon_ms = unix_ms() as i64;
    for version in [Some(oldest), Some(newest).filter(|newest| *newest > held.version)].into_iter().flatten() {
        let Some(refs) = read_version(store, shape, version, &mut read, report).await? else { return Ok(()) };
        let Some(through) = named_by(store, shape, &refs, |manifest| !held.live.contains(manifest)).await? else { return Ok(()) };
        if !held.bears_out(store, &refs, &through).await? {
            return Ok(());
        }
        horizon_ms = horizon_ms.min(refs.written_ms);
        kept.extend(refs.objects.into_keys().chain(through.into_keys()));
    }
    let horizon_ms = horizon_ms - older.as_millis() as i64;
    let (mut gone, mut bytes, mut unnamed, mut later) = (Vec::new(), 0, Vec::new(), HashMap::new());
    let own: HashSet<String> = versions.iter().map(|version| iceberg::version_objects(store, *version).0).collect();
    for (path, (size, stored_ms)) in held.others {
        if path.ends_with(".metadata.json") && !own.contains(&path) {
            unnamed.push(path.clone());
        }
        if stored_ms >= horizon_ms || kept.contains(&path) {
            continue;
        }
        match orphan(&path, oldest) {
            Some(true) => {
                bytes += size;
                gone.push(path);
            }
            Some(false) => {
                later.insert(path, size);
            }
            None => report.unknown += 1,
        }
    }
    if anothers {
        // Last, so that a look that is cut off leaves what says whose the files are.
        for path in iceberg::anothers_versions(store, unnamed.into_iter().filter(|path| later.contains_key(path)).collect()).await? {
            bytes += later[&path];
            gone.push(path);
        }
    } else if !gone.is_empty() {
        if let Some(other) = iceberg::anothers_files(store, unnamed).await? {
            return Err(other.into());
        }
    }
    (report.orphans, report.orphan_bytes) = (report.orphans + gone.len() as u64, report.orphan_bytes + bytes);
    if !dry_run {
        report.failed_deletes += delete(store, line, gone).await?;
    }
    Ok(())
}

/// One look over the store: retire old versions, then look for files no
/// version names when the configuration says to and no version lies apart.
pub async fn run(store: &Store, shape: Shape, cfg: &UpkeepConfig, dry_run: bool, report: &mut Report) -> Result<()> {
    let (mut held, mut line) = (None, Line::begun(store).await?);
    iceberg::not_set_back(store).await?;
    retire_by(store, shape, cfg.keep, dry_run, report, &mut held, &mut line).await?;
    // The look keeps what the oldest version and the newest name. A version
    // apart names files of its own, which its writer may be about to commit
    // once more, and only the lowest such is the oldest: none is looked for.
    if report.versions_apart > 0 && cfg.orphans_after.is_some() {
        report.orphans_not_looked_for = true;
        eprintln!("upkeep: files no version names are not looked for in {} while versions lie apart in it", store.url);
    } else if let Some(older) = cfg.orphans_after {
        sweep_by(store, shape, older, cfg.anothers, dry_run, report, held, &mut line).await?;
    }
    Ok(())
}

/// The same for a server: counted in its metrics, and a failure is said and
/// left for the next look.
pub async fn run_counted(store: &Store, shape: Shape, cfg: &UpkeepConfig, metrics: &Metrics) {
    let started = Instant::now();
    let mut report = Report::default();
    match run(store, shape, cfg, false, &mut report).await {
        Ok(()) => metrics.upkeep_runs.fetch_add(1, Relaxed),
        Err(err) => {
            eprintln!("upkeep failed, to be tried again: {err:#}");
            metrics.upkeep_failures.fetch_add(1, Relaxed)
        }
    };
    metrics.upkeep_versions.fetch_add(report.versions_retired, Relaxed);
    metrics.upkeep_versions_without_a_list.fetch_add(report.versions_without_a_list, Relaxed);
    // As of this look of a table kept by its own directory, where it came
    // to list the table's versions.
    if store.pointer.is_none() && report.newest_version > 0 {
        let mut apart = metrics.versions_apart.lock().expect("nothing panics that holds it");
        apart.insert(store.url.clone(), report.versions_apart);
        metrics.upkeep_versions_apart.store(apart.values().sum(), Relaxed);
    }
    metrics.upkeep_objects.fetch_add(report.data_files + report.index_files + report.metadata_files + report.orphans, Relaxed);
    metrics.upkeep_bytes.fetch_add(report.bytes + report.orphan_bytes, Relaxed);
    metrics.upkeep_orphans.fetch_add(report.orphans, Relaxed);
    metrics.upkeep_failed_deletes.fetch_add(report.failed_deletes, Relaxed);
    metrics.upkeep_ns.fetch_add(started.elapsed().as_nanos() as u64, Relaxed);
}

#[derive(Args, Debug, Clone)]
pub struct UpkeepArgs {
    /// The table: file:///dir, s3://bucket/prefix or gs://bucket/prefix.
    #[arg(long)]
    pub table: SinkSpec,
    #[arg(long, default_value = "us-west-2")]
    pub region: String,
    #[arg(long, default_value = "otel")]
    pub shape: Shape,
    #[arg(long, default_value = "none")]
    pub partition: Partition,
    /// Seconds a version is kept after another has taken its place: a
    /// question that began on it may still be reading its files. Quickwit
    /// keeps a split it has marked for deletion 32 minutes.
    #[arg(long, default_value_t = 1920.0)]
    pub keep_secs: f64,
    /// Also delete files no version names, once they are this many seconds
    /// older than the oldest version kept. Not given: they are left. Zero
    /// asks for no such age and deletes them, where --upkeep-orphan-secs 0
    /// of a server or a compactor leaves them.
    #[arg(long)]
    pub orphan_secs: Option<f64>,
    /// With --orphan-secs, the files of another table too that lie at the
    /// table's place, which are left without this: of one that the table was
    /// made over by a release before 1.0.5, because the catalog had lost it,
    /// or of the one that was made over the table before it was had back.
    /// Its rows are gone with them. Run it again a day later, for the files
    /// that were younger than that.
    #[arg(long, requires = "orphan_secs")]
    pub of_another_table: bool,
    /// First take out of the table the commits whose rows are all older
    /// than this many seconds. Not given: every row is kept.
    #[arg(long)]
    pub retention_secs: Option<f64>,
    /// Say what would be deleted and delete nothing.
    #[arg(long)]
    pub dry_run: bool,
}

/// Take old versions of a table out of the store, by hand: what a server
/// started with --upkeep does as it runs.
pub fn run_upkeep(args: UpkeepArgs) -> Result<()> {
    let Some(store) = Store::open(&args.table, &args.region)? else { bail!("give the table's location, not null") };
    // Whichever way this ends, with an error after a commit too, the names a commit writes again are waited for first.
    let report = tokio::runtime::Builder::new_multi_thread().enable_all().build()?.block_on(crate::sink::settling(async {
        let started = Instant::now();
        let options = TableOptions { shape: args.shape, partition: args.partition, ..Default::default() };
        let Some(mut table) = Table::open(store.clone(), options).await? else { return Err(iceberg::no_table_at(&store).await) };
        let keep = Duration::from_secs_f64(args.keep_secs);
        // Rows past the table's retention leave it first.
        let dropped = match args.retention_secs {
            Some(secs) => Some(drop_old(&mut table, Duration::from_secs_f64(secs), &HashSet::new(), args.dry_run).await?),
            None => None,
        };
        // Old snapshots leave the metadata first, then their versions the store.
        let expired = match args.dry_run {
            true => None,
            false => table.expire(unix_ms() as i64 - keep.as_millis() as i64).await?,
        };
        // The newest file list under its fixed name, if a writer left it behind.
        let republished = match args.dry_run {
            true => false,
            false => table.republish().await?,
        };
        let cfg = UpkeepConfig { keep, interval: Duration::ZERO, orphans_after: args.orphan_secs.map(Duration::from_secs_f64), retention: None, anothers: args.of_another_table };
        let mut report = Report::default();
        let outcome = run(&store, args.shape, &cfg, args.dry_run, &mut report).await;
        let mut json = serde_json::to_value(&report)?;
        // The lists that were there and could not be read, or did not say
        // what what they are of says, in all this command did.
        json["lists_passed_over"] = iceberg::lists_passed_over().into();
        json["table"] = store.url.clone().into();
        json["dry_run"] = args.dry_run.into();
        json["dropped"] = serde_json::to_value(dropped)?;
        json["rows_left"] = table.total_rows().into();
        json["expire_commit"] = expired.map(|outcome| outcome.version).into();
        json["file_list_rewritten"] = republished.into();
        json["versions_left"] = iceberg::versions(&store).await?.len().into();
        json["seconds"] = ((started.elapsed().as_secs_f64() * 1000.0).round() / 1000.0).into();
        if let Err(err) = outcome {
            json["error"] = format!("{err:#}").into();
        }
        Ok(json)
    }))?;
    println!("{report}");
    Ok(())
}

#[cfg(test)]
mod tests {
    use object_store::PutPayload;

    use super::*;
    use crate::iceberg::{DataFile, IndexFile, LiveFile, ManifestRef, ReadAt};

    fn file(store: &Store, name: &str, rows: u64) -> DataFile {
        DataFile {
            path: store.url_for(&format!("data/{name}.parquet")),
            size: 100,
            rows,
            min_ts_ns: 1_700_000_000_000_000_000,
            max_ts_ns: 1_700_000_001_000_000_000,
            sorted: true,
            day: None,
            stats: None,
            index: Some(IndexFile { path: store.url_for(&format!("index/{name}.puffin")), size: 10, tail: 0 }),
            index_blob: None,
        }
    }

    /// Store an object of the size [`file`] says a data file or an index is.
    async fn put(store: &Store, path: &str) {
        let size = if path.starts_with("data/") { 100 } else { 10 };
        store.store.put(&store.key(path), PutPayload::from(vec![b'x'; size])).await.unwrap();
    }

    /// The names in one directory of the table, in order.
    fn names(dir: &std::path::Path, sub: &str) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(dir.join(sub)).unwrap().map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned()).collect();
        names.sort();
        names
    }

    /// Upkeep deletes nothing at the place of a table that its catalog does
    /// not have: that is the error of the look. Nor does it delete another
    /// table's files that a table was made anew over, by a release that did
    /// so of itself: the look says which version of that one is there, and
    /// how it is had back or let go of. So it is with the first one had back
    /// and the files of the one that was made anew, with what is said true of
    /// both. By hand they are deleted where somebody says so, and by any look
    /// where the table was made over them because somebody said so.
    #[tokio::test(flavor = "current_thread")]
    async fn upkeep_leaves_the_files_of_a_table_that_its_catalog_has_lost() {
        use crate::iceberg::tests::{all_under, made_anew_by_an_older_release, of_three_commits, there};
        let all = |anothers| UpkeepConfig { keep: Duration::ZERO, interval: Duration::ZERO, orphans_after: Some(Duration::ZERO), retention: None, anothers };
        for (told, by_hand) in [(false, false), (false, true), (true, false)] {
            let (dir, store, catalog, name, _) = of_three_commits().await;
            let at = catalog.current(&name).await.unwrap().unwrap();
            assert!(catalog.forget(&name).await.unwrap());
            let metrics = Metrics::default();
            let before = all_under(&dir);
            run_counted(&store, Shape::Otel, &all(false), &metrics).await;
            assert_eq!((metrics.upkeep_runs.load(Relaxed), metrics.upkeep_failures.load(Relaxed)), (0, 1));
            let said = format!("{:#}", run(&store, Shape::Otel, &all(false), false, &mut Report::default()).await.unwrap_err());
            assert!(said.contains(&format!("has no table {name}, and the files of one lie at {}", store.url)), "{said}");
            // Nor is it a good end where the table goes from its catalog right after the look's first question.
            catalog.lag(1, &at);
            let gone = format!("{:#}", retire(&store, Shape::Otel, Duration::ZERO, false, &mut Report::default()).await.unwrap_err());
            assert!(gone.contains(&format!("has no table {name}, and the files of one lie at {}", store.url)), "{gone}");
            assert!(all_under(&dir) == before);

            match told {
                true => drop(Table::open_or_create(store.clone(), TableOptions { over_old: true, ..TableOptions::default() }).await.unwrap()),
                false => made_anew_by_an_older_release(&dir, &store).await,
            }
            let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
            table.append(&[there(&store, "new", 2).await], None).await.unwrap();
            let before = all_under(&dir);
            std::thread::sleep(Duration::from_millis(5));
            let olds = || ["f1", "f2", "f3"].iter().filter(|file| dir.join(format!("data/{file}.parquet")).exists()).count();
            if !told {
                // The table's own versions that are past go as ever, and nothing else.
                let mut report = Report::default();
                let said = format!("{:#}", run(&store, Shape::Otel, &all(false), false, &mut report).await.unwrap_err());
                says_both(&said, &store.url, &name, 4, 150, &at);
                assert_eq!((report.orphans, report.orphan_bytes, report.versions_retired, olds()), (0, 0, 1, 3), "{report:?}");
                let after = all_under(&dir);
                let gone: Vec<_> = before.keys().filter(|file| !after.contains_key(*file)).collect();
                assert_eq!(gone.len(), 2, "the first version of the new table and its list: {gone:?}");
            }
            if told || by_hand {
                let mut report = Report::default();
                run(&store, Shape::Otel, &all(by_hand), false, &mut report).await.unwrap();
                assert!(report.orphans >= 3 && olds() == 0, "{report:?}");
                // What is left of the other is no table, and no more is what a node leaves that made this one at the
                // same time and was the later: the looks after this one have nothing to hold back for.
                let now = catalog.current(&name).await.unwrap().unwrap();
                let mut first: serde_json::Value = serde_json::from_slice(&std::fs::read(now.strip_prefix("file://").unwrap()).unwrap()).unwrap();
                (first["table-uuid"], first["snapshots"], first["current-snapshot-id"]) = (serde_json::json!("2cd22b57-5127-4198-92ba-e4e67c79821b"), serde_json::json!([]), serde_json::json!(-1));
                first["properties"].as_object_mut().unwrap().retain(|property, _| property != iceberg::MADE_OVER_PROPERTY);
                std::fs::write(dir.join(crate::catalog::metadata_name(1)), first.to_string()).unwrap();
                let left = std::fs::File::create(dir.join("data/no-versions.parquet")).unwrap();
                left.set_modified(std::time::SystemTime::now() - Duration::from_secs(3600)).unwrap();
                run(&store, Shape::Otel, &all(false), false, &mut Report::default()).await.unwrap();
                assert!(!dir.join("data/no-versions.parquet").exists() && dir.join("data/new.parquet").exists());
            } else {
                // Gone back to, the table is whole, and the looks are good ones until something is due.
                let anew = catalog.current(&name).await.unwrap().unwrap();
                let said = crate::catalog::point(&catalog, &name, &at, "us-west-2").await.unwrap();
                assert_eq!((&said["rows"], &said["version_before"]), (&serde_json::json!(150), &serde_json::json!(2)));
                run(&store, Shape::Otel, &UpkeepConfig { orphans_after: Some(Duration::from_secs(3600)), ..all(false) }, false, &mut Report::default()).await.unwrap();
                let rows = async || iceberg::read_snapshot(&store, Shape::Otel).await.unwrap().unwrap().rows;
                assert_eq!((olds(), rows().await), (3, 150));
                // The one made anew is the other now, and is let go of.
                let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
                table.append(&[there(&store, "f4", 1).await], None).await.unwrap();
                std::thread::sleep(Duration::from_millis(5));
                // What the versions before it have is due once no version is kept that is older than the other's files.
                table.expire(unix_ms() as i64).await.unwrap().unwrap();
                std::thread::sleep(Duration::from_millis(5));
                let said = format!("{:#}", run(&store, Shape::Otel, &all(false), false, &mut Report::default()).await.unwrap_err());
                says_both(&said, &store.url, &name, 2, 20, &anew);
                assert!(dir.join("data/new.parquet").exists());
                run(&store, Shape::Otel, &all(true), false, &mut Report::default()).await.unwrap();
                assert!(!dir.join("data/new.parquet").exists());
                run(&store, Shape::Otel, &all(false), false, &mut Report::default()).await.unwrap();
                assert_eq!((olds(), rows().await), (3, 160));
            }
            assert!(catalog.forget(&name).await.unwrap());
            std::fs::remove_dir_all(&dir).ok();
        }
    }

    /// A look finds what to delete by the version that the catalog named as it
    /// began. Where the catalog comes to name another line of versions after
    /// that, nothing is deleted any more, at whichever step the look is: not
    /// the files of a table that was had back from under one made anew over
    /// it, nor what an earlier version names that the table was put back to.
    #[tokio::test(flavor = "current_thread")]
    async fn a_look_deletes_nothing_once_the_catalog_names_another_line_of_versions() {
        use crate::iceberg::tests::{all_under, named_before, of_three_commits, there};
        let (dir, store, catalog, name, table) = of_three_commits().await;
        let (at, older) = (catalog.current(&name).await.unwrap().unwrap(), named_before(&table, 2));
        // Of commits within one millisecond each is dated one after the last, ahead of the clock: all are past after this.
        let pause = || std::thread::sleep(Duration::from_millis(100));
        let rows = async || iceberg::read_snapshot(&store, Shape::Otel).await.unwrap().unwrap().rows;
        let said = |now: u64, was: u64| format!("the catalog at {} names version {now} of {name} now, and does not show that it was made from version {was}, by which this look over the store went: nothing more is deleted by it", catalog.place());

        // The look began by the table made anew, which has the old one's files deleted, and the
        // old one is named again before its first question, its second, and so on to the last, right
        // before it deletes.
        assert!(catalog.forget(&name).await.unwrap());
        pause();
        drop(Table::open_or_create(store.clone(), TableOptions { over_old: true, ..TableOptions::default() }).await.unwrap());
        pause();
        let anew = catalog.current(&name).await.unwrap().unwrap();
        let orphans = UpkeepConfig { orphans_after: Some(Duration::ZERO), keep: Duration::from_secs(3600), interval: Duration::ZERO, retention: None, anothers: false };
        let (asked, mut report) = (catalog.asked.load(std::sync::atomic::Ordering::SeqCst), Report::default());
        run(&store, Shape::Otel, &orphans, true, &mut report).await.unwrap();
        assert!(report.orphans > 3, "{report:?}");
        let questions = u32::try_from(catalog.asked.load(std::sync::atomic::Ordering::SeqCst) - asked).unwrap();
        crate::catalog::point(&catalog, &name, &at, "us-west-2").await.unwrap();
        let before = all_under(&dir);
        for early in 1..=questions {
            catalog.lag(early, &anew);
            let looked = run(&store, Shape::Otel, &orphans, false, &mut Report::default()).await;
            catalog.lag(0, "");
            assert!(all_under(&dir) == before, "after {early} of {questions} questions: {looked:?}");
            if early == questions {
                assert_eq!(format!("{:#}", looked.unwrap_err()), said(4, 1));
            }
        }
        assert_eq!(rows().await, 150);

        // Or it was retiring versions: an earlier one is named by then, and next one that was made on that.
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        pause();
        table.expire(unix_ms() as i64).await.unwrap().unwrap();
        let at = catalog.current(&name).await.unwrap().unwrap();
        pause();
        let mut line = Line::begun(&store).await.unwrap();
        assert!(catalog.swap(&name, Some(&at), &older).await.unwrap());
        let look = async |line: &mut Line| {
            let before = all_under(&dir);
            let said = format!("{:#}", retire_by(&store, Shape::Otel, Duration::ZERO, false, &mut Report::default(), &mut None, line).await.unwrap_err());
            assert!(all_under(&dir) == before, "{said}");
            said
        };
        let from_older = || TableOptions { from_older: true, ..TableOptions::default() };
        let mut second = Table::open_or_create(store.clone(), from_older()).await.unwrap();
        for n in 0..4 {
            second.append(&[there(&store, &format!("g{n}"), 1).await], None).await.unwrap();
        }
        second.expire(unix_ms() as i64).await.unwrap().unwrap();
        assert_eq!(second.version(), 7);
        pause();
        assert_eq!(look(&mut line).await, said(7, 5));
        assert!(catalog.forget(&name).await.unwrap());
        assert!(line.goes_on(&store).await.unwrap_err().to_string().contains(&format!("has no table {name}")));

        // Commits on the look's own line stop none, however many: here more than one version's log names.
        assert!(catalog.swap(&name, None, &at).await.unwrap());
        let mut table = Table::open_or_create(store.clone(), from_older()).await.unwrap();
        for n in 0..45 {
            table.append(&[there(&store, &format!("h{n}"), 1).await], None).await.unwrap();
        }
        line.goes_on(&store).await.unwrap();
        pause();
        table.expire(unix_ms() as i64).await.unwrap().unwrap();
        pause();
        let mut report = Report::default();
        retire_by(&store, Shape::Otel, Duration::ZERO, false, &mut report, &mut None, &mut line).await.unwrap();
        assert_eq!((report.versions_retired, report.newest_version), (50, 51), "{report:?}");
        assert_eq!(rows().await, 600);
        assert!(catalog.forget(&name).await.unwrap());
        std::fs::remove_dir_all(&dir).ok();
    }

    /// In a real database, where `SIGLAKE_TEST_CATALOG` names one: another
    /// session has the catalog's tables locked from the first question of a
    /// look on, from its second, and so on to the last, right before it
    /// deletes. The look waits for as long as a statement may and fails: that
    /// it could not be asked is never taken for the answer that nothing has
    /// changed. Once the lock is let go of the next deletes what is due.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_look_that_cannot_ask_for_a_lock_deletes_nothing() {
        use crate::catalog::tests::{drop_database, own_database};
        use crate::iceberg::tests::{all_under, session, there};
        let Some(url) = std::env::var("SIGLAKE_TEST_CATALOG").ok().filter(|url| !url.trim().is_empty()) else { return };
        let own = own_database(url.trim()).await;
        let catalog = crate::catalog::Catalog::postgres_waiting(&own, Duration::from_millis(500));
        let name = crate::catalog::TableName { namespace: "tests".into(), table: "locked".into() };
        let dir = std::env::temp_dir().join(format!("siglake-look-locked-{}", uuid::Uuid::now_v7().simple()));
        let store = Store::open(&crate::sink::SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap().in_catalog(catalog.clone(), name.clone());
        // Older than every version of the table, so that it is due.
        let _nobodys = there(&store, "nobodys", 1).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        table.append(&[there(&store, "f1", 7).await], None).await.unwrap();
        let orphans = UpkeepConfig { orphans_after: Some(Duration::ZERO), keep: Duration::from_secs(3600), interval: Duration::ZERO, retention: None, anothers: false };
        let (at, before) = (catalog.current(&name).await.unwrap().unwrap(), all_under(&dir));

        let holder = session(&own).await;
        holder.batch_execute("BEGIN; LOCK TABLE iceberg_tables IN ACCESS EXCLUSIVE MODE").await.unwrap();
        let metrics = Metrics::default();
        run_counted(&store, Shape::Otel, &orphans, &metrics).await;
        assert_eq!((metrics.upkeep_runs.load(Relaxed), metrics.upkeep_failures.load(Relaxed)), (0, 1));
        let mut answered = 0;
        loop {
            assert!(all_under(&dir) == before, "after {answered} questions");
            answered += 1;
            catalog.lag(answered, &at);
            let asked = || catalog.asked.load(std::sync::atomic::Ordering::SeqCst);
            let before = asked();
            let mut report = Report::default();
            match run(&store, Shape::Otel, &orphans, false, &mut report).await {
                Err(err) => assert!(crate::catalog::waited_out(&err), "after {answered} questions: {err:#}"),
                Ok(()) => {
                    assert_eq!((asked() - before, report.orphans), (u64::from(answered), 1), "a look that deletes has each of its questions answered");
                    break;
                }
            }
        }
        holder.batch_execute("ROLLBACK").await.unwrap();
        catalog.lag(0, "");
        assert!(answered >= 3 && !dir.join("data/nobodys.parquet").exists() && dir.join("data/f1.parquet").exists(), "{answered} questions");
        assert_eq!(iceberg::read_snapshot(&store, Shape::Otel).await.unwrap().unwrap().rows, 70);
        drop((table, holder));
        drop_database(url.trim(), &own).await;
        std::fs::remove_dir_all(&dir).ok();
    }

    /// What a look says where two tables' files lie at one place: that one of
    /// the two was made over the other, and not which, the other's newest
    /// version, and what is done to keep this one or to have the other back.
    fn says_both(said: &str, url: &str, name: &crate::catalog::TableName, version: u64, rows: u64, file: &str) {
        for part in [
            format!("the files of another table lie at {url} beside those of {name}: one of the two was made over the other, "),
            format!("The other's newest version is {version}, with {rows} rows. "),
            format!("If {name} as it is now is the one to keep, let go of the other's files: SIGLAKE_CATALOG_TABLE={name} siglake upkeep --table {url} --orphan-secs 86400 --of-another-table, and again a day later"),
            format!("If the other is, kill every server and every compactor that writes {name} (SIGKILL"),
        ] {
            assert!(said.contains(&part), "{part:?} is not in {said:?}");
        }
        assert!(said.ends_with(&format!("siglake catalog point {name} {file}")), "{said}");
    }

    /// Of another table the version that is said is its newest, however many
    /// it has: whoever goes back to an older one has the rows committed since
    /// deleted. Where so many of its newest cannot be read that no more are
    /// asked for, or the one that is there cannot, its files are left all the
    /// same, and none is said.
    #[tokio::test(flavor = "current_thread")]
    async fn the_newest_of_many_versions_of_another_table_is_said() {
        use crate::iceberg::tests::{made_anew_by_an_older_release, of_three_commits, there};
        let (dir, store, catalog, name, mut table) = of_three_commits().await;
        let file = there(&store, "small", 1).await;
        for n in 5..=70 {
            table.append(&[crate::iceberg::DataFile { path: file.path.replace("small", &format!("s{n}")), ..file.clone() }], None).await.unwrap();
        }
        let at = catalog.current(&name).await.unwrap().unwrap();
        assert!(catalog.forget(&name).await.unwrap());
        made_anew_by_an_older_release(&dir, &store).await;
        let mut anew = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        anew.append(&[there(&store, "new", 2).await], None).await.unwrap();
        // What a try of the table's own has left is not the other's, though its number is higher.
        let own = dir.join(crate::catalog::metadata_name(80));
        std::fs::copy(catalog.current(&name).await.unwrap().unwrap().strip_prefix("file://").unwrap(), &own).unwrap();
        std::thread::sleep(Duration::from_millis(5));
        let all = UpkeepConfig { keep: Duration::from_secs(3600), interval: Duration::ZERO, orphans_after: Some(Duration::ZERO), retention: None, anothers: false };
        let look = async |store: &Store| format!("{:#}", run(store, Shape::Otel, &all, false, &mut Report::default()).await.unwrap_err());
        says_both(&look(&store).await, &store.url, &name, 70, 150 + 66 * 10, &at);
        std::fs::remove_file(own).unwrap();
        // And at the start that finds the table gone once more.
        let anews = catalog.current(&name).await.unwrap().unwrap();
        assert!(catalog.forget(&name).await.unwrap());
        let said = format!("{:#}", Table::open_or_create(store.clone(), TableOptions::default()).await.err().unwrap());
        assert!(said.contains(&format!("The newest version there is 70, with 810 rows. To have that table back, put it into the catalog again: siglake catalog point {name} {at}. ")), "{said}");
        assert!(catalog.swap(&name, None, &anews).await.unwrap());

        // The lists that its newest seventeen versions name are gone.
        let lists = |version: u64| {
            let file = std::fs::read_dir(dir.join("metadata")).unwrap().map(|entry| entry.unwrap().file_name().into_string().unwrap()).find(|name| name.starts_with(&format!("{version:05}-"))).unwrap();
            let doc: serde_json::Value = serde_json::from_slice(&std::fs::read(dir.join("metadata").join(file)).unwrap()).unwrap();
            dir.join("metadata").join(doc["snapshots"].as_array().unwrap().last().unwrap()["manifest-list"].as_str().unwrap().rsplit('/').next().unwrap())
        };
        for version in 54..=70 {
            std::fs::remove_file(lists(version)).unwrap();
        }
        let said = look(&store).await;
        assert!(said.contains(" The other's newest versions cannot be read. ") && !said.contains("catalog point"), "{said}");
        assert!(dir.join("data/f1.parquet").exists());
        // Let go of by hand it is gone, its versions too, and the looks after that are good ones. What the table itself has
        // under a later number is left: a commit may be about to name it.
        let kept = std::fs::read(at.strip_prefix("file://").unwrap()).unwrap();
        let own = dir.join(crate::catalog::metadata_name(90));
        std::fs::copy(anews.strip_prefix("file://").unwrap(), &own).unwrap();
        let long_ago = |file: std::fs::File| file.set_modified(std::time::SystemTime::now() - Duration::from_secs(3600)).unwrap();
        long_ago(std::fs::File::options().append(true).open(own).unwrap());
        run(&store, Shape::Otel, &UpkeepConfig { anothers: true, ..all.clone() }, false, &mut Report::default()).await.unwrap();
        let left = |from: u64| std::fs::read_dir(dir.join("metadata")).unwrap().filter(|entry| crate::catalog::version_of(entry.as_ref().unwrap().file_name().to_str().unwrap()).is_some_and(|version| version >= from)).count();
        assert_eq!((dir.join("data/f1.parquet").exists(), dir.join("data/new.parquet").exists(), left(3), left(90)), (false, true, 1, 1));
        let orphan = || long_ago(std::fs::File::create(dir.join("data/f1.parquet")).unwrap());
        orphan();
        run(&store, Shape::Otel, &all, false, &mut Report::default()).await.unwrap();
        assert!(!dir.join("data/f1.parquet").exists());
        orphan();
        std::fs::write(at.strip_prefix("file://").unwrap(), kept).unwrap();
        // The one version that is there cannot be read either.
        assert_eq!(look(&store).await, said);
        assert!(dir.join("data/f1.parquet").exists());
        assert!(catalog.forget(&name).await.unwrap());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_delete_the_store_refuses_is_asked_again() {
        let dir = std::env::temp_dir().join(format!("siglake-upkeep-test-{}", uuid::Uuid::now_v7().simple()));
        let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
        let paths: Vec<String> = (0..40).map(|n| format!("data/{n}.parquet")).collect();
        for path in &paths {
            put(&store, path).await;
        }
        // A store that refuses half its deletes: asked once, some stay;
        // asked again often enough, none does.
        let refusing = Store { store: crate::faults::failing(store.store.clone(), "delete=0.5,seed=11"), ..store.clone() };
        let failed = delete_waiting(&refusing, &mut Line::default(), paths[..20].to_vec(), &[]).await.unwrap();
        assert!(failed > 0 && !names(&dir, "data").is_empty());
        let no_wait = [Duration::ZERO; 24];
        assert_eq!(delete_waiting(&refusing, &mut Line::default(), paths.clone(), &no_wait).await.unwrap(), 0);
        assert!(names(&dir, "data").is_empty(), "{:?}", names(&dir, "data"));
        // Nothing to delete is nothing asked.
        let never = Store { store: crate::faults::failing(store.store.clone(), "delete=1"), ..store.clone() };
        assert_eq!(delete_waiting(&never, &mut Line::default(), Vec::new(), &[]).await.unwrap(), 0);
        assert_eq!(delete_waiting(&never, &mut Line::default(), paths[..3].to_vec(), &no_wait[..2]).await.unwrap(), 3);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn old_versions_leave_a_table_kept_in_a_catalog() {
        let dir = std::env::temp_dir().join(format!("siglake-upkeep-test-{}", uuid::Uuid::now_v7().simple()));
        let catalog = crate::catalog::Catalog::for_tests();
        let name = crate::catalog::TableName { namespace: "tests".to_string(), table: format!("t_{}", uuid::Uuid::now_v7().simple()) };
        let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap().in_catalog(catalog.clone(), name.clone());
        let pause = || tokio::time::sleep(Duration::from_millis(20));

        // As in the test after this one: version 1 is the empty table, 2 and
        // 3 add a file each, 4 puts one merged file in the place of both, 5
        // adds another.
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        for name in ["a", "b", "c", "merged"] {
            put(&store, &format!("data/{name}.parquet")).await;
            put(&store, &format!("index/{name}.puffin")).await;
        }
        table.append(&[file(&store, "a", 10)], None).await.unwrap();
        table.append(&[file(&store, "b", 20)], None).await.unwrap();
        let groups = table.list_files().await.unwrap();
        let replaced: Vec<(ManifestRef, Vec<LiveFile>)> = table.manifests().to_vec().into_iter().zip(groups).map(|(m, files)| (m, files.as_ref().clone())).collect();
        table.replace(&replaced, &[file(&store, "merged", 30)]).await.unwrap();
        table.append(&[file(&store, "c", 5)], None).await.unwrap();
        // What an attempt at version 3 that lost its swap would have left,
        // had it not taken its file away: a version of nothing.
        let lost = crate::catalog::metadata_name(3);
        put(&store, &lost).await;
        assert_eq!(iceberg::versions(&store).await.unwrap(), [1, 2, 3, 4, 5]);
        let before = iceberg::read_snapshot(&store, Shape::Otel).await.unwrap().unwrap();
        pause().await;

        let expired = table.expire(unix_ms() as i64).await.unwrap().unwrap();
        assert_eq!((expired.version, expired.snapshot_id), (6, before.snapshot_id));
        pause().await;
        let mut report = Report::default();
        retire(&store, Shape::Otel, Duration::ZERO, false, &mut report).await.unwrap();
        assert_eq!((report.versions_retired, report.data_files, report.index_files, report.failed_deletes), (5, 2, 2, 0));
        assert_eq!(iceberg::versions(&store).await.unwrap(), [6]);
        assert_eq!(names(&dir, "data"), ["c.parquet", "merged.parquet"]);

        // One metadata file is the table's, the one the catalog names; the
        // other is the lost attempt's, which a sweep takes once its version
        // is behind the oldest kept.
        let at = catalog.current(&name).await.unwrap().unwrap();
        let metadata: Vec<String> = names(&dir, "metadata").into_iter().filter(|name| name.ends_with(".metadata.json")).collect();
        assert_eq!(metadata.len(), 2, "{metadata:?}");
        assert!(metadata.iter().any(|name| at.ends_with(name.as_str())) && metadata.iter().any(|name| lost.ends_with(name.as_str())));
        assert_eq!(orphan(&lost, 6), Some(true));
        assert_eq!(orphan(&at[store.url.len() + 1..], 6), Some(false));

        let after = iceberg::read_snapshot(&store, Shape::Otel).await.unwrap().unwrap();
        let slow = iceberg::read_snapshot_from_manifests(&store, Shape::Otel).await.unwrap().unwrap();
        assert_eq!((after.version, after.rows, &after.files), (6, before.rows, &before.files));
        assert_eq!(&slow.files, &before.files);
        // And it is written to as before.
        let mut reopened = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        put(&store, "data/d.parquet").await;
        put(&store, "index/d.puffin").await;
        assert_eq!(reopened.append(&[file(&store, "d", 1)], None).await.unwrap().version, 7);
        assert!(catalog.forget(&name).await.unwrap());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn old_versions_leave_the_store_and_the_table_reads_the_same() {
        let dir = std::env::temp_dir().join(format!("siglake-upkeep-test-{}", uuid::Uuid::now_v7().simple()));
        let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
        let pause = || tokio::time::sleep(Duration::from_millis(20));

        // Two files no version will name, older than every version: one of
        // a kind the table writes and one that is not.
        put(&store, "data/stray.parquet").await;
        put(&store, "data/notes.txt").await;
        pause().await;

        // Version 1 is the empty table, 2 and 3 add a file each, 4 puts one
        // merged file in the place of both, 5 adds another.
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        for name in ["a", "b", "c", "merged"] {
            put(&store, &format!("data/{name}.parquet")).await;
            put(&store, &format!("index/{name}.puffin")).await;
        }
        table.append(&[file(&store, "a", 10)], None).await.unwrap();
        table.append(&[file(&store, "b", 20)], None).await.unwrap();
        let groups = table.list_files().await.unwrap();
        let replaced: Vec<(ManifestRef, Vec<LiveFile>)> = table.manifests().to_vec().into_iter().zip(groups).map(|(m, files)| (m, files.as_ref().clone())).collect();
        table.replace(&replaced, &[file(&store, "merged", 30)]).await.unwrap();
        table.append(&[file(&store, "c", 5)], None).await.unwrap();
        assert_eq!(iceberg::versions(&store).await.unwrap(), [1, 2, 3, 4, 5]);
        let before = iceberg::read_snapshot(&store, Shape::Otel).await.unwrap().unwrap();
        pause().await;

        // Within the grace period nothing goes.
        let mut report = Report::default();
        retire(&store, Shape::Otel, Duration::from_secs(3600), false, &mut report).await.unwrap();
        assert_eq!((report.oldest_version, report.newest_version, report.versions_retired), (1, 5, 0));

        // Past it, only what no snapshot the table names needs: the empty
        // first version.
        let mut report = Report::default();
        retire(&store, Shape::Otel, Duration::ZERO, false, &mut report).await.unwrap();
        assert_eq!((report.versions_retired, report.data_files, report.metadata_files), (1, 0, 2));
        assert_eq!(iceberg::versions(&store).await.unwrap(), [2, 3, 4, 5]);

        // A dry run says what would go once the snapshots have left the
        // metadata, and deletes nothing.
        let mut dry = Report::default();
        retire(&store, Shape::Otel, Duration::ZERO, true, &mut dry).await.unwrap();
        assert_eq!((dry.versions_retired, dry.data_files, dry.index_files, dry.bytes), (3, 2, 2, 220));
        assert_eq!(names(&dir, "data"), ["a.parquet", "b.parquet", "c.parquet", "merged.parquet", "notes.txt", "stray.parquet"]);

        // The snapshots leave the metadata in a commit that adds none, and
        // then their versions leave the store: with version 3 read from its
        // manifests, its file list being gone.
        assert!(table.expire(unix_ms() as i64 - 3_600_000).await.unwrap().is_none());
        let expired = table.expire(unix_ms() as i64).await.unwrap().unwrap();
        assert_eq!((expired.version, expired.snapshot_id), (6, before.snapshot_id));
        std::fs::remove_file(dir.join("metadata/v3.files.json.zst")).unwrap();
        pause().await;
        let mut report = Report::default();
        retire(&store, Shape::Otel, Duration::ZERO, false, &mut report).await.unwrap();
        assert_eq!((report.versions_retired, report.data_files, report.index_files, report.bytes, report.failed_deletes), (4, 2, 2, 220, 0));
        assert_eq!(iceberg::versions(&store).await.unwrap(), [6]);
        assert_eq!(names(&dir, "data"), ["c.parquet", "merged.parquet", "notes.txt", "stray.parquet"]);
        assert_eq!(names(&dir, "index"), ["c.puffin", "merged.puffin"]);

        // The table reads as it did, from its file list and from its
        // manifests, and nothing it names is missing.
        let after = iceberg::read_snapshot(&store, Shape::Otel).await.unwrap().unwrap();
        let slow = iceberg::read_snapshot_from_manifests(&store, Shape::Otel).await.unwrap().unwrap();
        assert_eq!((after.version, after.snapshot_id, after.rows, &after.files), (6, before.snapshot_id, before.rows, &before.files));
        assert_eq!((after.listed, slow.listed, &slow.files), (true, false, &before.files));
        let current = iceberg::version_refs(&store, Shape::Otel, 6, true).await.unwrap().unwrap();
        assert!(!current.partial && current.objects.keys().all(|path| dir.join(path).exists()));
        // Of the metadata there is left what version 6 names, its own two
        // objects, the hint and the newest file list under its fixed name.
        assert_eq!(names(&dir, "metadata").len(), current.objects.values().filter(|(kind, _)| *kind == RefKind::Metadata).count() + 4);
        assert!(dir.join(iceberg::CURRENT_LIST).exists());

        // The file nothing names goes when asked for, and the one that is
        // not the table's kind stays.
        let mut report = Report::default();
        sweep(&store, Shape::Otel, Duration::from_secs(3600), false, &mut report).await.unwrap();
        assert_eq!((report.orphans, report.unknown), (0, 0));
        sweep(&store, Shape::Otel, Duration::ZERO, false, &mut report).await.unwrap();
        assert_eq!((report.orphans, report.orphan_bytes, report.unknown, report.failed_deletes), (1, 100, 1, 0));
        assert_eq!(names(&dir, "data"), ["c.parquet", "merged.parquet", "notes.txt"]);

        // And the table goes on.
        put(&store, "data/d.parquet").await;
        put(&store, "index/d.puffin").await;
        let outcome = table.append(&[file(&store, "d", 1)], None).await.unwrap();
        assert_eq!(outcome.version, 7);
        assert_eq!(iceberg::read_snapshot(&store, Shape::Otel).await.unwrap().unwrap().rows, before.rows + 1);
        std::fs::remove_dir_all(dir).ok();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_version_is_read_by_its_number_for_as_long_as_the_store_has_it() {
        let dir = std::env::temp_dir().join(format!("siglake-upkeep-test-{}", uuid::Uuid::now_v7().simple()));
        let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
        let pause = || tokio::time::sleep(Duration::from_millis(20));
        let newest = || async { iceberg::read_snapshot(&store, Shape::Otel).await.unwrap().unwrap() };
        let sorted = |files: &[LiveFile]| -> Vec<LiveFile> {
            let mut files = files.to_vec();
            files.sort_by(|a, b| a.path.cmp(&b.path));
            files
        };

        // Version 1 is the empty table, 2 and 3 add a file each, 4 puts one
        // merged file in the place of both, 5 adds another: no two of them
        // hold the same files, and what each held is kept as it was read
        // while it was the newest.
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        for name in ["a", "b", "c", "merged"] {
            put(&store, &format!("data/{name}.parquet")).await;
            put(&store, &format!("index/{name}.puffin")).await;
        }
        let mut were = vec![newest().await];
        table.append(&[file(&store, "a", 10)], None).await.unwrap();
        were.push(newest().await);
        table.append(&[file(&store, "b", 20)], None).await.unwrap();
        were.push(newest().await);
        let groups = table.list_files().await.unwrap();
        let replaced: Vec<(ManifestRef, Vec<LiveFile>)> = table.manifests().to_vec().into_iter().zip(groups).map(|(m, files)| (m, files.as_ref().clone())).collect();
        table.replace(&replaced, &[file(&store, "merged", 30)]).await.unwrap();
        were.push(newest().await);
        table.append(&[file(&store, "c", 5)], None).await.unwrap();
        were.push(newest().await);
        assert_eq!(were.iter().map(|was| (was.version, was.rows, was.files.len())).collect::<Vec<_>>(), [(1, 0, 0), (2, 10, 1), (3, 30, 2), (4, 30, 1), (5, 35, 2)]);

        // Every version is read by its number, from its list and from its
        // manifests, as the files it held; and a version the table never had
        // is no version, not a table of no files.
        let all = |were: Vec<iceberg::Snapshot>| {
            let store = store.clone();
            async move {
                for lists in [true, false] {
                    for was in &were {
                        let read = iceberg::read_snapshot_at(&store, Shape::Otel, was.version, lists).await.unwrap().read().unwrap_or_else(|| panic!("version {} is not read", was.version));
                        assert_eq!((read.version, read.snapshot_id, read.rows, read.listed), (was.version, was.snapshot_id, was.rows, lists));
                        assert_eq!(sorted(&read.files), sorted(&was.files), "version {}", was.version);
                    }
                }
            }
        };
        all(were.clone()).await;
        for lists in [true, false] {
            assert!(matches!(iceberg::read_snapshot_at(&store, Shape::Otel, 6, lists).await.unwrap(), ReadAt::Gone));
            assert!(matches!(iceberg::read_snapshot_at(&store, Shape::Otel, 0, lists).await.unwrap(), ReadAt::Gone));
        }
        assert!(iceberg::read_snapshot_at(&store, Shape::Traces, 3, true).await.is_err());

        // A look within the grace period takes nothing: every version is
        // there, its list too, for as long as it is kept.
        pause().await;
        let mut report = Report::default();
        retire(&store, Shape::Otel, Duration::from_secs(3600), false, &mut report).await.unwrap();
        assert_eq!(report.versions_retired, 0);
        assert!((1..=5).all(|version| dir.join(format!("metadata/v{version}.files.json.zst")).exists()));
        all(were.clone()).await;

        // A version without its list, or with the list of another version
        // in its place, is read from its manifests; and so is one whose list
        // is of a layout that this program does not know, though it can be
        // read as one that it does.
        let list = dir.join("metadata/v3.files.json.zst");
        let stored = std::fs::read(&list).unwrap();
        let mut later: serde_json::Value = serde_json::from_slice(&zstd::stream::decode_all(&stored[..]).unwrap()).unwrap();
        assert!(later["format"].as_u64().is_some_and(|format| format <= 2), "{later}");
        later["format"] = 3.into();
        let later = zstd::bulk::compress(&serde_json::to_vec(&later).unwrap(), 3).unwrap();
        for other in [None, Some(std::fs::read(dir.join("metadata/v2.files.json.zst")).unwrap()), Some(b"not a file list".to_vec()), Some(later)] {
            match other {
                Some(bytes) => std::fs::write(&list, bytes).unwrap(),
                None => std::fs::remove_file(&list).unwrap(),
            }
            let read = iceberg::read_snapshot_at(&store, Shape::Otel, 3, true).await.unwrap().read().unwrap();
            assert_eq!((read.version, read.rows, read.listed, sorted(&read.files)), (3, 30, false, sorted(&were[2].files)));
        }
        std::fs::write(&list, stored).unwrap();

        // Past the grace period the versions another has taken the place of
        // leave the store, and none of them is read: not from a list, not
        // from manifests, and not as the newest version in its place.
        table.expire(unix_ms() as i64).await.unwrap().unwrap();
        pause().await;
        let mut report = Report::default();
        retire(&store, Shape::Otel, Duration::ZERO, false, &mut report).await.unwrap();
        assert_eq!((report.versions_retired, iceberg::versions(&store).await.unwrap()), (5, vec![6]));
        for lists in [true, false] {
            for version in 1..=5 {
                assert!(matches!(iceberg::read_snapshot_at(&store, Shape::Otel, version, lists).await.unwrap(), ReadAt::Gone), "version {version}");
            }
            let read = iceberg::read_snapshot_at(&store, Shape::Otel, 6, lists).await.unwrap().read().unwrap();
            assert_eq!((read.version, read.rows, sorted(&read.files)), (6, 35, sorted(&were[4].files)));
        }
        std::fs::remove_dir_all(dir).ok();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_version_that_is_leaving_the_store_is_read_as_its_own_files_or_not_at_all() {
        let dir = std::env::temp_dir().join(format!("siglake-upkeep-test-{}", uuid::Uuid::now_v7().simple()));
        let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
        let newest = || async { iceberg::read_snapshot(&store, Shape::Otel).await.unwrap().unwrap() };
        let sorted = |files: &[LiveFile]| -> Vec<LiveFile> {
            let mut files = files.to_vec();
            files.sort_by(|a, b| a.path.cmp(&b.path));
            files
        };
        // Versions 2 and 3 add a file each, 4 puts one merged file in the
        // place of both, 5 adds another: version 3 holds two files that no
        // later version has, in manifests that no later version has.
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        for name in ["a", "b", "c", "merged"] {
            put(&store, &format!("data/{name}.parquet")).await;
            put(&store, &format!("index/{name}.puffin")).await;
        }
        table.append(&[file(&store, "a", 10)], None).await.unwrap();
        table.append(&[file(&store, "b", 20)], None).await.unwrap();
        let third = newest().await;
        let groups = table.list_files().await.unwrap();
        let replaced: Vec<(ManifestRef, Vec<LiveFile>)> = table.manifests().to_vec().into_iter().zip(groups).map(|(m, files)| (m, files.as_ref().clone())).collect();
        table.replace(&replaced, &[file(&store, "merged", 30)]).await.unwrap();
        table.append(&[file(&store, "c", 5)], None).await.unwrap();
        let fifth = newest().await;
        assert_eq!((third.version, third.files.len(), fifth.version, fifth.files.len()), (3, 2, 5, 2));

        // What version 3 names and version 4 does not, as the look that
        // retires it finds them: its two files with their indexes, and its
        // manifests with the list of them.
        let (this, next) = (iceberg::version_refs(&store, Shape::Otel, 3, true).await.unwrap().unwrap(), iceberg::version_refs(&store, Shape::Otel, 4, true).await.unwrap().unwrap());
        let alone = |metadata: bool| -> Vec<String> { this.objects.iter().filter(|(path, (kind, _))| !next.objects.contains_key(*path) && (*kind == RefKind::Metadata) == metadata).map(|(path, _)| path.clone()).collect() };
        let (files, manifests) = (alone(false), alone(true));
        assert!(files.len() == 4 && manifests.len() >= 2, "{files:?} {manifests:?}");
        let (metadata, list) = iceberg::version_objects(&store, 3);
        // Read by its number, from its list and from its manifests.
        let read = |lists: bool| {
            let store = store.clone();
            async move { iceberg::read_snapshot_at(&store, Shape::Otel, 3, lists).await }
        };
        // The version as it was, and never another's files or fewer.
        let is_third = |read: ReadAt, listed: bool| {
            let read = read.read().expect("the version");
            assert_eq!((read.version, read.snapshot_id, read.rows, read.listed, sorted(&read.files)), (3, third.snapshot_id, 30, listed, sorted(&third.files)));
        };

        // It leaves the store as `retire` takes it out. First what it
        // alone names. With its files gone it is still read, by its list
        // and by its manifests, as the files it held: whoever reads one of
        // them is told by the store that it is gone.
        for path in &files {
            std::fs::remove_file(dir.join(path)).unwrap();
        }
        is_third(read(true).await.unwrap(), true);
        is_third(read(false).await.unwrap(), false);
        // With its manifests gone as well, its list still says its files.
        // Its metadata names manifests that are not there: read from them
        // it fails, in words that say what is missing, and is neither a
        // version of fewer files nor no version.
        for path in &manifests {
            std::fs::remove_file(dir.join(path)).unwrap();
        }
        is_third(read(true).await.unwrap(), true);
        let failed = format!("{:#}", read(false).await.unwrap_err());
        assert!(failed.contains("is missing"), "{failed}");
        // Then its metadata. The list is the last of it: by the list it is
        // the files it held, and without lists it is gone.
        std::fs::remove_file(dir.join(&metadata)).unwrap();
        is_third(read(true).await.unwrap(), true);
        assert!(matches!(read(false).await.unwrap(), ReadAt::Gone));
        // A list in the place of its own that is another version's, or
        // none, is not taken for it: the version is gone.
        let stored = std::fs::read(dir.join(&list)).unwrap();
        for other in [std::fs::read(dir.join("metadata/v5.files.json.zst")).unwrap(), b"not a file list".to_vec()] {
            std::fs::write(dir.join(&list), other).unwrap();
            assert!(matches!(read(true).await.unwrap(), ReadAt::Gone));
        }
        std::fs::write(dir.join(&list), stored).unwrap();
        // And then its list.
        std::fs::remove_file(dir.join(&list)).unwrap();
        for lists in [true, false] {
            assert!(matches!(read(lists).await.unwrap(), ReadAt::Gone));
        }
        // The versions after it are as they were throughout.
        for lists in [true, false] {
            let read = iceberg::read_snapshot_at(&store, Shape::Otel, 5, lists).await.unwrap().read().unwrap();
            assert_eq!((read.version, read.rows, sorted(&read.files)), (5, 35, sorted(&fifth.files)));
        }
        std::fs::remove_dir_all(dir).ok();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_version_of_a_table_kept_in_a_catalog_is_read_by_its_number_from_its_list() {
        let dir = std::env::temp_dir().join(format!("siglake-upkeep-test-{}", uuid::Uuid::now_v7().simple()));
        let catalog = crate::catalog::Catalog::for_tests();
        let name = crate::catalog::TableName { namespace: "tests".to_string(), table: format!("t_{}", uuid::Uuid::now_v7().simple()) };
        let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap().in_catalog(catalog.clone(), name.clone());
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        table.append(&[file(&store, "a", 10)], None).await.unwrap();
        let second = iceberg::read_snapshot(&store, Shape::Otel).await.unwrap().unwrap();
        table.append(&[file(&store, "b", 20)], None).await.unwrap();
        // Another program, which has met none of the table's versions: it
        // reads an earlier one from that version's list.
        let other = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap().in_catalog(catalog.clone(), name.clone());
        let read = iceberg::read_snapshot_at(&other, Shape::Otel, 2, true).await.unwrap().read().unwrap();
        assert_eq!((read.version, read.rows, read.listed, &read.files), (2, 10, true, &second.files));
        // The metadata of a version it has not met it cannot name: told to
        // read without lists, or of a version whose list is gone, it reads
        // no version, and says that it could not name one, which is not
        // that the store has none: the store has this one. The program
        // that wrote the versions has met them.
        assert!(matches!(iceberg::read_snapshot_at(&other, Shape::Otel, 2, false).await.unwrap(), ReadAt::Unnamed));
        let wrote = iceberg::read_snapshot_at(&store, Shape::Otel, 2, false).await.unwrap().read().unwrap();
        assert_eq!((wrote.version, wrote.rows, wrote.listed, &wrote.files), (2, 10, false, &second.files));
        std::fs::remove_file(dir.join("metadata/v2.files.json.zst")).unwrap();
        assert!(matches!(iceberg::read_snapshot_at(&other, Shape::Otel, 2, true).await.unwrap(), ReadAt::Unnamed));
        // Nor can it tell a version that never was from one it cannot name.
        assert!(matches!(iceberg::read_snapshot_at(&other, Shape::Otel, 9, true).await.unwrap(), ReadAt::Unnamed));
        // A version the program has met, whose metadata the store no longer
        // has, is gone, and said to be.
        std::fs::remove_file(dir.join(store.pointer.as_ref().unwrap().file(2).unwrap())).unwrap();
        assert!(matches!(iceberg::read_snapshot_at(&store, Shape::Otel, 2, true).await.unwrap(), ReadAt::Gone));
        assert!(catalog.forget(&name).await.unwrap());
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A file whose rows end `ago` before now.
    fn file_of(store: &Store, name: &str, rows: u64, ago: Duration) -> DataFile {
        let end = (unix_ms() as i64 - ago.as_millis() as i64) * 1_000_000;
        DataFile { min_ts_ns: end - 1_000_000_000, max_ts_ns: end, ..file(store, name, rows) }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_tables_own_retention_is_kept_with_it_and_comes_before_what_its_keeper_is_told() {
        use crate::iceberg::Retention;
        let dir = std::env::temp_dir().join(format!("siglake-own-retention-test-{}", uuid::Uuid::now_v7().simple()));
        let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
        let (day, week) = (Duration::from_secs(86_400), Duration::from_secs(7 * 86_400));
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        for name in ["old", "new"] {
            put(&store, &format!("data/{name}.parquet")).await;
            put(&store, &format!("index/{name}.puffin")).await;
        }
        let delta = crate::aggregates::TableAggregates { rows: 1, files: 1, ..Default::default() };
        table.append(&[file_of(&store, "old", 10, 3 * day)], Some(&delta)).await.unwrap();
        table.append(&[file_of(&store, "new", 50, Duration::from_secs(3600))], Some(&delta)).await.unwrap();

        // A table that says nothing keeps its rows as long as its keeper is told.
        assert_eq!(table.retention(), Retention::Unsaid);
        assert_eq!((table.retention().or(Some(week)), table.retention().or(None)), (Some(week), None));

        // Told two days, the table says so to whoever opens it, and to a
        // keeper that was told a week or nothing; saying it again commits nothing.
        let version = table.version();
        assert!(table.set_retention(Retention::For(2 * day)).await.unwrap());
        assert!(!table.set_retention(Retention::For(2 * day)).await.unwrap());
        assert_eq!(table.version(), version + 1);
        let mut opened = Table::open(store.clone(), TableOptions::default()).await.unwrap().unwrap();
        assert_eq!(opened.retention(), Retention::For(2 * day));
        assert_eq!((opened.retention().or(Some(week)), opened.retention().or(None)), (Some(2 * day), Some(2 * day)));
        let kept = opened.retention().or(Some(week)).unwrap();
        assert_eq!(drop_old(&mut opened, kept, &HashSet::new(), false).await.unwrap().rows, 10);
        assert_eq!(opened.total_rows(), 50);

        // For ever is the table's word too, whatever the keeper is told; and
        // the word taken away leaves the keeper's.
        assert!(opened.set_retention(Retention::Forever).await.unwrap());
        assert_eq!((opened.retention(), opened.retention().or(Some(day))), (Retention::Forever, None));
        assert!(opened.set_retention(Retention::Unsaid).await.unwrap());
        assert_eq!((opened.retention(), opened.retention().or(Some(day))), (Retention::Unsaid, Some(day)));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn commits_past_the_retention_leave_the_table_and_then_the_store() {
        let dir = std::env::temp_dir().join(format!("siglake-retention-test-{}", uuid::Uuid::now_v7().simple()));
        let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
        let pause = || tokio::time::sleep(Duration::from_millis(20));
        let (hour, day) = (Duration::from_secs(3600), Duration::from_secs(86_400));
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        for name in ["old", "older", "mixed-old", "mixed-new", "new", "undated", "later"] {
            put(&store, &format!("data/{name}.parquet")).await;
            put(&store, &format!("index/{name}.puffin")).await;
        }
        // Four commits: two of rows three and four days old, one that holds
        // an old file beside a new one, one of an hour ago; and a fifth
        // whose file does not say when its rows are of.
        let delta = crate::aggregates::TableAggregates { rows: 1, files: 1, ..Default::default() };
        table.append(&[file_of(&store, "old", 10, 3 * day)], Some(&delta)).await.unwrap();
        table.append(&[file_of(&store, "older", 20, 4 * day)], Some(&delta)).await.unwrap();
        table.append(&[file_of(&store, "mixed-old", 30, 3 * day), file_of(&store, "mixed-new", 40, hour)], Some(&delta)).await.unwrap();
        table.append(&[file_of(&store, "new", 50, hour)], Some(&delta)).await.unwrap();
        table.append(&[DataFile { min_ts_ns: 0, max_ts_ns: 0, ..file(&store, "undated", 5) }], Some(&delta)).await.unwrap();
        assert!(table.aggregates().is_some());
        assert_eq!((table.version(), table.total_rows(), table.manifests().len()), (6, 155, 5));

        // Kept for a week, nothing goes; a dry run of two days says what
        // would and changes nothing; a merge reading a commit keeps it.
        let none = HashSet::new();
        assert_eq!(drop_old(&mut table, 7 * day, &none, false).await.unwrap(), Dropped::default());
        let would = Dropped { commits: 2, files: 2, rows: 30, bytes: 220 };
        assert_eq!(drop_old(&mut table, 2 * day, &none, true).await.unwrap(), would);
        assert_eq!((table.version(), table.total_rows()), (6, 155));
        let busy: HashSet<String> = [table.manifests()[0].path.clone()].into();
        assert_eq!(drop_old(&mut table, 2 * day, &busy, true).await.unwrap(), Dropped { commits: 1, files: 1, rows: 20, bytes: 110 });

        // Kept for two days: the two commits whose every file is older go,
        // in one snapshot that says so, and the commit with one file still
        // in time stays whole. The aggregates end.
        assert_eq!(drop_old(&mut table, 2 * day, &none, false).await.unwrap(), would);
        assert_eq!((table.version(), table.total_rows()), (7, 125));
        assert!(table.aggregates().is_none());
        let live = |table: &Table| table.manifests().iter().filter(|m| m.added_files > 0).count();
        assert_eq!((table.manifests().len(), live(&table)), (4, 3));
        let read = iceberg::read_snapshot(&store, Shape::Otel).await.unwrap().unwrap();
        let slow = iceberg::read_snapshot_from_manifests(&store, Shape::Otel).await.unwrap().unwrap();
        let names_of = |files: &[LiveFile]| -> Vec<String> { files.iter().map(|f| f.path.rsplit('/').next().unwrap().to_string()).collect() };
        assert_eq!((read.rows, slow.rows), (125, 125));
        assert_eq!(names_of(&read.files), ["mixed-old.parquet", "mixed-new.parquet", "new.parquet", "undated.parquet"]);
        assert_eq!(names_of(&slow.files), names_of(&read.files));
        let metadata: serde_json::Value = serde_json::from_slice(&std::fs::read(dir.join("metadata/v7.metadata.json")).unwrap()).unwrap();
        let summary = &metadata["snapshots"].as_array().unwrap().last().unwrap()["summary"];
        assert_eq!((summary["operation"].as_str(), summary["deleted-data-files"].as_str(), summary["deleted-records"].as_str(), summary["total-records"].as_str(), summary["total-data-files"].as_str()), (Some("delete"), Some("2"), Some("30"), Some("125"), Some("4")));

        // Nothing more to drop, and the next commit's list leaves the
        // manifest of deleted files out.
        assert_eq!(drop_old(&mut table, 2 * day, &none, false).await.unwrap(), Dropped::default());
        assert_eq!(table.version(), 7);
        table.append(&[file_of(&store, "later", 1, hour)], None).await.unwrap();
        assert_eq!((table.version(), table.total_rows(), table.manifests().len(), live(&table)), (8, 126, 4, 4));

        // The dropped files are in the store until the versions that named
        // them are retired, and then they are not; what the table names is.
        assert_eq!(names(&dir, "data").len(), 7);
        pause().await;
        table.expire(unix_ms() as i64).await.unwrap().unwrap();
        pause().await;
        let mut report = Report::default();
        retire(&store, Shape::Otel, Duration::ZERO, false, &mut report).await.unwrap();
        assert_eq!((report.data_files, report.index_files, report.failed_deletes), (2, 2, 0));
        assert_eq!(names(&dir, "data"), ["later.parquet", "mixed-new.parquet", "mixed-old.parquet", "new.parquet", "undated.parquet"]);
        assert_eq!(names(&dir, "index"), ["later.puffin", "mixed-new.puffin", "mixed-old.puffin", "new.puffin", "undated.puffin"]);
        let current = iceberg::version_refs(&store, Shape::Otel, table.version(), true).await.unwrap().unwrap();
        assert!(!current.partial && current.objects.keys().all(|path| dir.join(path).exists()));
        assert_eq!(iceberg::read_snapshot(&store, Shape::Otel).await.unwrap().unwrap().rows, 126);

        // Kept for a minute: every commit that says when its rows are of
        // goes, and the table goes on with the one that does not.
        assert_eq!(drop_old(&mut table, Duration::from_secs(60), &none, false).await.unwrap(), Dropped { commits: 3, files: 4, rows: 121, bytes: 440 });
        assert_eq!(table.total_rows(), 5);
        assert_eq!(names_of(&iceberg::read_snapshot_from_manifests(&store, Shape::Otel).await.unwrap().unwrap().files), ["undated.parquet"]);
        std::fs::remove_dir_all(dir).ok();
    }

    /// A manifest that does not list what the table's list says is left out
    /// when settled commits are gathered, and the others are gathered. What
    /// is past a table's retention stays where the gathered manifest that
    /// lists it is such a one, and neither counts what it left. Nothing is
    /// committed where there is nothing else to gather.
    #[tokio::test(flavor = "current_thread")]
    async fn a_damaged_manifest_is_left_out_of_a_gathering_and_of_retention() {
        let dir = std::env::temp_dir().join(format!("siglake-upkeep-left-out-test-{}", uuid::Uuid::now_v7().simple()));
        let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
        let hour = Duration::from_secs(3600);
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        let aged = |n: u32| -> DataFile {
            let end = (unix_ms() as i64 - (hour * n).as_millis() as i64) * 1_000_000;
            DataFile { min_ts_ns: end - 1_000_000_000, max_ts_ns: end, ..file(&store, &format!("f{n:03}"), 6_000_000) }
        };
        // The manifest with another file's name where the `n`th file's was.
        let misname = |manifest: &ManifestRef, n: u32| {
            let object = dir.join(manifest.path.strip_prefix(&format!("{}/", store.url)).unwrap());
            let whole = std::fs::read(&object).unwrap();
            let name = format!("data/f{n:03}.parquet");
            let at = (0..whole.len()).find(|&at| whole[at..].starts_with(name.as_bytes())).unwrap();
            let mut damaged = whole.clone();
            damaged[at + "data/f00".len()] ^= 1;
            std::fs::write(&object, damaged).unwrap();
            (object, whole)
        };
        for n in 1..=100 {
            table.append(&[aged(n)], None).await.unwrap();
        }
        misname(&table.manifests()[49], 50);
        let commits = commits_of(&mut table).await.unwrap();
        let settled: Vec<ManifestRef> = commits.iter().map(|(manifest, _)| manifest.clone()).collect();
        assert_eq!(gather(&mut table, &commits, settled.clone()).await.unwrap(), Gathered { manifests: 99, files: 99 });
        assert!(table.manifests().len() == 2 && table.manifests().iter().any(|stays| stays.path == settled[49].path));

        // A hundred that are all damaged, and a gathered one with room.
        for n in 101..=200 {
            table.append(&[aged(n)], None).await.unwrap();
            misname(table.manifests().last().unwrap(), n);
        }
        let commits = commits_of(&mut table).await.unwrap();
        let settled: Vec<ManifestRef> = commits.iter().filter(|(manifest, _)| !iceberg::is_gathered(&manifest.path)).map(|(manifest, _)| manifest.clone()).collect();
        let version = table.version();
        assert_eq!((settled.len(), gather(&mut table, &commits, settled).await.unwrap()), (101, Gathered::default()));
        assert_eq!((table.version(), table.total_rows()), (version, 200 * 6_000_000));

        // Sixty hours and a half are kept. Commits go by the table's list;
        // of the gathered manifest nothing until it is put back.
        let gathered = table.manifests().iter().find(|m| iceberg::is_gathered(&m.path)).unwrap().clone();
        let (object, whole) = misname(&gathered, 7);
        let (kept, none) = (hour * 60 + Duration::from_secs(1800), HashSet::new());
        let gone = |commits: u64, files: u64| Dropped { commits, files, rows: files * 6_000_000, bytes: files * 110 };
        assert_eq!(drop_old(&mut table, kept, &none, false).await.unwrap(), gone(100, 100));
        assert_eq!(table.total_rows(), 100 * 6_000_000);
        assert_eq!(drop_old(&mut table, kept, &none, false).await.unwrap(), Dropped::default());
        std::fs::write(object, whole).unwrap();
        assert_eq!(drop_old(&mut table, kept, &none, false).await.unwrap(), gone(1, 40));
        assert_eq!(table.total_rows(), 60 * 6_000_000);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn settled_commits_are_listed_in_fewer_manifests_and_lose_their_old_files_one_by_one() {
        let dir = std::env::temp_dir().join(format!("siglake-gather-test-{}", uuid::Uuid::now_v7().simple()));
        let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
        let hour = Duration::from_secs(3600);
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        // A commit of one file too large for a merge to take, its rows `n` hours old.
        let aged = |n: u32| -> DataFile {
            let end = (unix_ms() as i64 - (hour * n).as_millis() as i64) * 1_000_000;
            DataFile { min_ts_ns: end - 1_000_000_000, max_ts_ns: end, ..file(&store, &format!("f{n:03}"), 6_000_000) }
        };
        for n in 1..=120 {
            put(&store, &format!("data/f{n:03}.parquet")).await;
            put(&store, &format!("index/f{n:03}.puffin")).await;
            table.append(&[aged(n)], None).await.unwrap();
        }
        // And one of a few rows of now, which waits for more like it.
        put(&store, "data/f000.parquet").await;
        put(&store, "index/f000.puffin").await;
        table.append(&[DataFile { rows: 10, ..aged(0) }], None).await.unwrap();
        let before = iceberg::read_snapshot(&store, Shape::Otel).await.unwrap().unwrap();
        let sorted = |files: &[LiveFile]| -> Vec<String> {
            let mut names: Vec<String> = files.iter().map(|f| f.path.rsplit('/').next().unwrap().to_string()).collect();
            names.sort();
            names
        };
        let (policy, none) = (crate::merge::Policy::default(), HashSet::new());
        let commits = commits_of(&mut table).await.unwrap();
        let settled = crate::merge::settled(commits.clone(), &policy, crate::merge::newest_ns(&commits), &none);
        assert_eq!((table.manifests().len(), settled.len()), (121, 120));

        // Fewer than a hundred are left as they are. The 120 are listed in
        // one manifest by one snapshot, and the table is the same table.
        let version = table.version();
        assert_eq!(gather(&mut table, &commits, settled[..99].to_vec()).await.unwrap(), Gathered::default());
        assert_eq!(table.version(), version);
        assert_eq!(gather(&mut table, &commits, settled).await.unwrap(), Gathered { manifests: 120, files: 120 });
        assert_eq!((table.version(), table.manifests().len(), table.total_rows()), (version + 1, 2, before.rows));
        assert!(iceberg::is_gathered(&table.manifests()[0].path));
        let read = iceberg::read_snapshot(&store, Shape::Otel).await.unwrap().unwrap();
        let slow = iceberg::read_snapshot_from_manifests(&store, Shape::Otel).await.unwrap().unwrap();
        assert!(read.listed);
        assert_eq!((read.rows, slow.rows, sorted(&read.files), sorted(&slow.files)), (before.rows, before.rows, sorted(&before.files), sorted(&before.files)));
        let commits = commits_of(&mut table).await.unwrap();
        assert!(crate::merge::settled(commits.clone(), &policy, crate::merge::newest_ns(&commits), &none).is_empty());

        // A hundred more: they go into the gathered manifest that has room,
        // which is written again with them.
        for n in 121..=220 {
            put(&store, &format!("data/f{n:03}.parquet")).await;
            put(&store, &format!("index/f{n:03}.puffin")).await;
            table.append(&[aged(n)], None).await.unwrap();
        }
        let commits = commits_of(&mut table).await.unwrap();
        let settled = crate::merge::settled(commits.clone(), &policy, crate::merge::newest_ns(&commits), &none);
        assert_eq!(gather(&mut table, &commits, settled).await.unwrap(), Gathered { manifests: 100, files: 100 });
        let gathered: Vec<i32> = table.manifests().iter().filter(|m| iceberg::is_gathered(&m.path)).map(|m| m.existing_files).collect();
        assert_eq!((table.manifests().len(), gathered), (2, vec![220]));
        assert_eq!(iceberg::read_snapshot(&store, Shape::Otel).await.unwrap().unwrap().files.len(), 221);

        // Kept for five days and half an hour: the hundred files older
        // than that go from among the others, and no more.
        let kept = hour * 120 + Duration::from_secs(1800);
        let would = Dropped { commits: 1, files: 100, rows: 600_000_000, bytes: 100 * 110 };
        assert_eq!(drop_old(&mut table, kept, &none, true).await.unwrap(), would);
        assert_eq!(drop_old(&mut table, kept, &none, false).await.unwrap(), would);
        assert_eq!(table.total_rows(), 120 * 6_000_000 + 10);
        let listed: Vec<(i32, i32)> = table.manifests().iter().filter(|m| iceberg::is_gathered(&m.path)).map(|m| (m.existing_files, m.deleted_files)).collect();
        assert_eq!(listed, [(120, 100)]);
        let read = iceberg::read_snapshot(&store, Shape::Otel).await.unwrap().unwrap();
        let slow = iceberg::read_snapshot_from_manifests(&store, Shape::Otel).await.unwrap().unwrap();
        assert_eq!((read.files.len(), sorted(&read.files)), (121, sorted(&slow.files)));
        assert!(sorted(&read.files).iter().all(|name| name.as_str() <= "f120.parquet"));
        assert_eq!(drop_old(&mut table, kept, &none, false).await.unwrap(), Dropped::default());

        // The versions before are retired: the files dropped leave the
        // store, and with them the manifests that were gathered and the
        // gathered manifests written again. Every file the table lists
        // through its gathered manifest stays, at each step.
        assert_eq!(names(&dir, "data").len(), 221);
        // The commits came faster than one a millisecond and each is dated
        // after the one before it: the clock is let pass the last of them.
        let passed = |version: u64| {
            let store = store.clone();
            async move {
                let written = iceberg::version_refs(&store, Shape::Otel, version, false).await.unwrap().unwrap().written_ms;
                while unix_ms() as i64 <= written + 5 {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
        };
        passed(table.version()).await;
        table.expire(unix_ms() as i64).await.unwrap().unwrap();
        passed(table.version()).await;
        let mut report = Report::default();
        retire(&store, Shape::Otel, Duration::ZERO, false, &mut report).await.unwrap();
        assert_eq!((report.data_files, report.index_files, report.failed_deletes), (100, 100, 0));
        assert_eq!((names(&dir, "data").len(), names(&dir, "index").len()), (121, 121));
        let kinds = |suffix: &str| names(&dir, "metadata").iter().filter(|name| name.ends_with(suffix)).count();
        assert_eq!((kinds("-g0.avro"), kinds("-g0.files.json.zst"), kinds("-m0.avro")), (1, 1, 1));
        let current = iceberg::version_refs(&store, Shape::Otel, table.version(), true).await.unwrap().unwrap();
        assert!(!current.partial && current.objects.keys().all(|path| dir.join(path).exists()));
        assert_eq!(current.gathered.len(), 1);
        let through = iceberg::gathered_refs(&store, Shape::Otel, &current.gathered[0]).await.unwrap().unwrap();
        assert!(through.len() == 240 && through.iter().all(|(path, _, _)| dir.join(path).exists()));
        // A look for files no version names takes none of them.
        let mut report = Report::default();
        sweep(&store, Shape::Otel, Duration::ZERO, false, &mut report).await.unwrap();
        assert_eq!((report.failed_deletes, names(&dir, "data").len(), names(&dir, "index").len()), (0, 121, 121));
        assert_eq!((kinds("-g0.avro"), kinds("-g0.files.json.zst"), kinds("-m0.avro")), (1, 1, 1));
        let read = iceberg::read_snapshot(&store, Shape::Otel).await.unwrap().unwrap();
        assert_eq!((read.rows, read.files.len()), (120 * 6_000_000 + 10, 121));
        std::fs::remove_dir_all(dir).ok();
    }

    /// A table whose versions are dated two days ahead of this machine's
    /// clock, as a writer whose clock ran fast dates them. Files stored now
    /// that wait for their commit are older than a day by that date and by
    /// no clock: the look for files no version names leaves them, and their
    /// commit holds. A file no version names that is older than a day by
    /// the present goes as before.
    #[tokio::test(flavor = "current_thread")]
    async fn a_table_dated_ahead_of_the_clock_keeps_the_files_that_wait_for_their_commit() {
        let dir = std::env::temp_dir().join(format!("siglake-upkeep-test-{}", uuid::Uuid::now_v7().simple()));
        let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
        let day = Duration::from_secs(86_400);
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        put(&store, "data/a.parquet").await;
        put(&store, "index/a.puffin").await;
        table.append(&[file(&store, "a", 10)], None).await.unwrap();
        assert_eq!(iceberg::versions(&store).await.unwrap(), [1, 2]);
        for version in [1, 2] {
            let at = dir.join(format!("metadata/v{version}.metadata.json"));
            let mut doc: serde_json::Value = serde_json::from_slice(&std::fs::read(&at).unwrap()).unwrap();
            doc["last-updated-ms"] = (unix_ms() as i64 + 2 * day.as_millis() as i64).into();
            std::fs::write(&at, doc.to_string()).unwrap();
        }
        let dated = iceberg::version_refs(&store, Shape::Otel, 1, true).await.unwrap().unwrap().written_ms;
        assert!(dated > unix_ms() as i64 + day.as_millis() as i64);

        // A file and its index stored now and not yet committed, and a file
        // of two days ago that no version names.
        put(&store, "data/waiting.parquet").await;
        put(&store, "index/waiting.puffin").await;
        put(&store, "data/stray.parquet").await;
        let old = std::time::SystemTime::now() - 2 * day;
        std::fs::File::options().write(true).open(dir.join("data/stray.parquet")).unwrap().set_modified(old).unwrap();

        let mut report = Report::default();
        sweep(&store, Shape::Otel, day, false, &mut report).await.unwrap();
        assert_eq!((report.orphans, report.unknown, report.failed_deletes), (1, 0, 0));
        assert_eq!(names(&dir, "data"), ["a.parquet", "waiting.parquet"]);
        assert_eq!(names(&dir, "index"), ["a.puffin", "waiting.puffin"]);

        // The commit that was waited for names what is there.
        let outcome = table.append(&[file(&store, "waiting", 5)], None).await.unwrap();
        assert_eq!(outcome.version, 3);
        let read = iceberg::read_snapshot(&store, Shape::Otel).await.unwrap().unwrap();
        assert_eq!((read.rows, read.files.len()), (15, 2));
        let current = iceberg::version_refs(&store, Shape::Otel, 3, true).await.unwrap().unwrap();
        assert!(!current.partial && current.objects.keys().all(|path| dir.join(path).exists()));
        std::fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn only_what_the_table_writes_is_an_orphan() {
        assert_eq!(orphan("metadata/0193a5b0c0de7000800000000000abcd-0000-g0.avro", 5), Some(true));
        assert_eq!(orphan("metadata/0193a5b0c0de7000800000000000abcd-0000-g0.files.json.zst", 5), Some(true));
        assert_eq!(orphan("data/x.parquet", 5), Some(true));
        assert_eq!(orphan("data/day=19000/x.parquet", 5), Some(true));
        assert_eq!(orphan("index/x.puffin", 5), Some(true));
        assert_eq!(orphan("metadata/version-hint.text", 5), Some(false));
        assert_eq!(orphan("metadata/current.files.json.zst", 5), Some(false));
        assert_eq!(orphan("metadata/v4.files.json.zst", 5), Some(true));
        assert_eq!(orphan("metadata/v5.metadata.json", 5), Some(false));
        assert_eq!(orphan("metadata/snap-1-0-abc.avro", 5), Some(true));
        assert_eq!(orphan("metadata/agg-1-0-abc.json", 5), Some(true));
        assert_eq!(orphan("metadata/readme.json", 5), None);
        assert_eq!(orphan("data/notes.txt", 5), None);
        assert_eq!(orphan("elsewhere/x.parquet", 5), None);
    }

    #[derive(clap::Parser)]
    struct AskedToKeepUp {
        #[command(flatten)]
        args: UpkeepArgs,
    }

    #[derive(clap::Parser)]
    struct AskedForAList {
        #[command(flatten)]
        args: crate::merge::FileListArgs,
    }

    /// A table of one version at `location`, a place in the tests' store
    /// in memory, made by a handle that writes its names as any object:
    /// and that handle.
    fn made(rt: &tokio::runtime::Runtime, location: &str) -> Store {
        let plain = Store { again: None, ..Store::open(&location.parse().unwrap(), "us-west-2").unwrap().unwrap() };
        rt.block_on(Table::open_or_create(plain.clone(), TableOptions::default())).unwrap();
        plain
    }

    /// `upkeep` and `file-list` wait once for the names their commits
    /// write again, for as long as a program about to end waits and no
    /// longer: here over a store that takes no write of such a name,
    /// where every wait runs out.
    #[test]
    fn upkeep_and_file_list_wait_once_for_the_names() {
        use clap::Parser;
        let _one = crate::sink::one_at_a_time().blocking_lock();
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let location = format!("file://{}/never-waited-{}", crate::sink::MEMORY_FOR_TESTS, std::process::id());
        let plain = made(&rt, &location);
        let ran_out = || crate::sink::WAITS.1.load(Relaxed);
        // The list's name gone: each program finds it so, and has it to write.
        let gone = || {
            let _ = rt.block_on(plain.store.delete(&plain.key(iceberg::CURRENT_LIST)));
        };
        gone();
        let before = ran_out();
        crate::merge::run_file_list(AskedForAList::parse_from(["file-list", "--table", &location]).args).unwrap();
        assert_eq!(ran_out() - before, 1);
        gone();
        let before = ran_out();
        run_upkeep(AskedToKeepUp::parse_from(["upkeep", "--table", &location]).args).unwrap();
        assert_eq!(ran_out() - before, 1);
    }

    /// `upkeep` and `file-list` have written the names their commits
    /// write again when they end: here the list's name, which each finds
    /// gone, in a store that does not say what a name holds, for it to be
    /// written, before whoever put the write off has come to wait for it.
    #[test]
    fn upkeep_and_file_list_end_with_the_names_written() {
        use clap::Parser;
        let _one = crate::sink::one_at_a_time().blocking_lock();
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let location = format!("file://{}/held-ended-{}", crate::sink::MEMORY_FOR_TESTS, std::process::id());
        let plain = made(&rt, &location);
        let key = plain.key(iceberg::CURRENT_LIST);
        let there = || rt.block_on(async { plain.store.get(&key).await.is_ok() });
        let left = crate::sink::rewrites_counted().left;
        rt.block_on(plain.store.delete(&key)).unwrap();
        crate::merge::run_file_list(AskedForAList::parse_from(["file-list", "--table", &location]).args).unwrap();
        assert!(there());
        rt.block_on(plain.store.delete(&key)).unwrap();
        run_upkeep(AskedToKeepUp::parse_from(["upkeep", "--table", &location]).args).unwrap();
        assert!(there());
        assert_eq!(crate::sink::rewrites_counted().left, left);
    }

    /// What a version names goes before the version, and a keeper may be far
    /// past it by the time another has listed the store: the version after it
    /// has gone as well.
    #[tokio::test(flavor = "current_thread")]
    async fn a_version_that_another_keeper_has_retired_is_not_called_damaged() {
        let dir = std::env::temp_dir().join(format!("siglake-upkeep-test-{}", uuid::Uuid::now_v7().simple()));
        let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        for name in ["a", "b", "c"] {
            put(&store, &format!("data/{name}.parquet")).await;
            put(&store, &format!("index/{name}.puffin")).await;
            table.append(&[file(&store, name, 10)], None).await.unwrap();
        }
        // One keeper has read version 2, whole, and once more when what it
        // names had begun to go. Another retires it, and those after it.
        let read = async || iceberg::version_refs(&store, Shape::Otel, 2, true).await.unwrap().unwrap();
        let whole = read().await;
        let second: serde_json::Value = serde_json::from_slice(&std::fs::read(dir.join("metadata/v2.metadata.json")).unwrap()).unwrap();
        let list = second["snapshots"][0]["manifest-list"].as_str().unwrap().rsplit('/').next().unwrap().to_string();
        let away = |name: &str| (dir.join("metadata").join(name), dir.join(name));
        for (at, away) in ["v2.files.json.zst", &list].map(away) {
            std::fs::rename(at, away).unwrap();
        }
        let partial = read().await;
        assert!(partial.partial && !whole.partial);
        for (at, away) in ["v2.files.json.zst", &list].map(away) {
            std::fs::rename(away, at).unwrap();
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        table.expire(unix_ms() as i64).await.unwrap().unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        retire(&store, Shape::Otel, Duration::ZERO, false, &mut Report::default()).await.unwrap();
        assert_eq!(iceberg::versions(&store).await.unwrap(), [5]);
        let held = Held { version: 2, live: HashSet::new(), others: HashMap::new() };
        let named = named_by(&store, Shape::Otel, &whole, |_| true).await.unwrap().unwrap();
        assert!(!held.bears_out(&store, &whole, &named).await.unwrap());
        assert!(named_by(&store, Shape::Otel, &partial, |_| true).await.unwrap().is_none());
        std::fs::remove_dir_all(dir).ok();
    }

    /// What a writer leaves that stopped between its put at a name upkeep
    /// had freed and its look: a version under the table's line. The table
    /// is opened and read at its newest version as before. The version
    /// stays, counted, with what it names, and the line is retired above
    /// it; files no version names are not looked for while it lies there,
    /// which is no failure of the look. A version put right under the
    /// line, with no gap, is known by its time, which is after that of the
    /// version above it, and is left in the same way.
    #[tokio::test(flavor = "current_thread")]
    async fn a_version_under_the_tables_line_is_left_and_the_line_retired_above_it() {
        let dir = std::env::temp_dir().join(format!("siglake-upkeep-test-{}", uuid::Uuid::now_v7().simple()));
        let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
        let pause = || tokio::time::sleep(Duration::from_millis(20));
        let at = |version: u64| dir.join(format!("metadata/v{version}.metadata.json"));
        let written = |version: u64, ms: i64| {
            let mut doc: serde_json::Value = serde_json::from_slice(&std::fs::read(at(version)).unwrap()).unwrap();
            doc["last-updated-ms"] = (unix_ms() as i64 + ms).into();
            std::fs::write(at(version), doc.to_string()).unwrap();
        };
        let opened = || async { Table::open(store.clone(), TableOptions::default()).await.unwrap().unwrap() };
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        for name in ["a", "b", "c", "d", "e"] {
            put(&store, &format!("data/{name}.parquet")).await;
            put(&store, &format!("index/{name}.puffin")).await;
        }
        // Versions 2 to 4 add a file each; 5 takes the old snapshots out of
        // the metadata, and the versions before it leave the store.
        table.append(&[file(&store, "a", 10)], None).await.unwrap();
        let second = std::fs::read(at(2)).unwrap();
        table.append(&[file(&store, "b", 20)], None).await.unwrap();
        table.append(&[file(&store, "c", 30)], None).await.unwrap();
        pause().await;
        table.expire(unix_ms() as i64).await.unwrap().unwrap();
        pause().await;
        retire(&store, Shape::Otel, Duration::ZERO, false, &mut Report::default()).await.unwrap();
        assert_eq!(iceberg::versions(&store).await.unwrap(), [5]);

        // A writer that had version 2 puts its 3, and stops.
        std::fs::write(at(3), &second).unwrap();
        written(3, 0);
        assert_eq!(iceberg::versions(&store).await.unwrap(), [3, 5]);
        // An open and a reader's start find the newest version, by the hint and by the listing.
        let hint = dir.join("metadata/version-hint.text");
        for hinted in [true, false] {
            assert_eq!(hint.exists(), hinted);
            let read = iceberg::read_snapshot(&store, Shape::Otel).await.unwrap().unwrap();
            assert_eq!((opened().await.version(), read.version, read.rows), (5, 5, 60));
            let _ = std::fs::remove_file(&hint);
        }

        // The table goes on, and its old versions are retired above that one.
        let mut behind = opened().await;
        table.append(&[file(&store, "d", 40)], None).await.unwrap();
        pause().await;
        table.expire(unix_ms() as i64).await.unwrap().unwrap();
        pause().await;
        let mut report = Report::default();
        retire(&store, Shape::Otel, Duration::ZERO, false, &mut report).await.unwrap();
        assert_eq!((report.oldest_version, report.newest_version, report.versions_apart, report.versions_retired), (3, 7, 1, 2));
        assert_eq!(iceberg::versions(&store).await.unwrap(), [3, 7]);
        assert_eq!(serde_json::to_value(&report).unwrap()["versions_apart"], 1);
        assert!(serde_json::to_value(Report::default()).unwrap().get("versions_apart").is_none());
        // Among the figures of the program that keeps the table: the
        // versions apart at its last look. A pass that was to look for
        // files no version names does not while one lies there, and has
        // not failed by that.
        let (metrics, looks) = (Metrics::default(), |orphans_after| UpkeepConfig { keep: Duration::ZERO, interval: Duration::ZERO, orphans_after, retention: None, anothers: false });
        run_counted(&store, Shape::Otel, &looks(None), &metrics).await;
        run_counted(&store, Shape::Otel, &looks(Some(Duration::ZERO)), &metrics).await;
        let figures = metrics.snapshot();
        assert_eq!((figures.upkeep_versions_apart, figures.upkeep_runs, figures.upkeep_failures), (1, 2, 0));

        // A writer that had version 5 puts its 6, right under the line,
        // and is held up there, between its put and its look, for longer
        // than versions are kept. As the store is meanwhile, and upkeep
        // reading it: the version names the file its writer is about to
        // commit again. Version 7 says when the version it was made from
        // was written, and this one says another time: a later one, or an
        // earlier one, as a writer's would whose clock is an hour behind.
        // It is not 7's forerunner: it is left with what it names, however
        // old it grows, and counted. (What the writer does is shown in
        // iceberg's tests; here its version is moved between the two
        // names.)
        let outcome = behind.append(&[file(&store, "e", 50)], None).await.unwrap();
        assert_eq!((outcome.version, outcome.conflicts), (8, 1));
        // Neither the hint nor a list of files says 8 meanwhile.
        let listed_8 = std::fs::read(dir.join("metadata/v8.files.json.zst")).unwrap();
        let unsaid = || {
            std::fs::remove_file(dir.join("metadata/v8.files.json.zst")).unwrap();
            std::fs::write(&hint, "7").unwrap();
        };
        std::fs::rename(at(8), at(6)).unwrap();
        unsaid();
        for ms in [3_600_000, -1, -3_600_000] {
            written(6, ms);
            let mut report = Report::default();
            retire(&store, Shape::Otel, Duration::ZERO, false, &mut report).await.unwrap();
            assert_eq!((report.versions_apart, report.versions_retired, iceberg::versions(&store).await.unwrap()), (2, 0, vec![3, 6, 7]));
        }
        // The writer looks at last, takes its 6 away and makes the commit
        // again on the newest version: nothing it names there is gone.
        std::fs::rename(at(6), at(8)).unwrap();
        std::fs::write(dir.join("metadata/v8.files.json.zst"), listed_8).unwrap();
        let committed = iceberg::version_refs(&store, Shape::Otel, 8, true).await.unwrap().unwrap();
        assert!(!committed.partial && names(&dir, "data").contains(&"e.parquet".to_string()));
        let read = iceberg::read_snapshot(&store, Shape::Otel).await.unwrap().unwrap();
        assert_eq!((read.version, read.rows), (8, 150));

        // Where the version above says nothing of the one it was made
        // from, as another program's may, the two times decide: a version
        // written after it is not its forerunner and is left, and one
        // written before it goes as an old version does, with what it
        // alone names.
        std::fs::rename(at(8), at(6)).unwrap();
        unsaid();
        let mut newest: serde_json::Value = serde_json::from_slice(&std::fs::read(at(7)).unwrap()).unwrap();
        newest["metadata-log"] = serde_json::Value::Array(Vec::new());
        std::fs::write(at(7), newest.to_string()).unwrap();
        for (ms, apart, retired, left) in [(3_600_000, 2, 0, vec![3, 6, 7]), (-3_600_000, 1, 1, vec![3, 7])] {
            written(6, ms);
            let mut report = Report::default();
            retire(&store, Shape::Otel, Duration::ZERO, false, &mut report).await.unwrap();
            assert_eq!((report.versions_apart, report.versions_retired, report.data_files, iceberg::versions(&store).await.unwrap()), (apart, retired, retired, left));
        }
        assert_eq!(names(&dir, "data"), ["a.parquet", "b.parquet", "c.parquet", "d.parquet"]);

        // By hand: the first one's metadata file deleted, nothing lies
        // apart, and the look for files no version names is made again.
        std::fs::remove_file(at(3)).unwrap();
        run_counted(&store, Shape::Otel, &looks(Some(Duration::ZERO)), &metrics).await;
        let figures = metrics.snapshot();
        assert_eq!((figures.upkeep_versions_apart, figures.upkeep_runs, figures.upkeep_failures), (0, 3, 0));
        std::fs::remove_dir_all(&dir).ok();
    }

    /// What a server of 1.0.1 left that woke, after a silence longer than
    /// versions are kept, with more than one commit to make: a run of
    /// versions at freed names, each on the one before, up to the table's
    /// line, where it joined the table again. There is no gap in the
    /// names. The last of the run is not the version that the one above it
    /// was made from: it is left, and it names every file of those
    /// commits. The ones before it are each the forerunner of the next,
    /// and are retired into it as old versions are.
    #[tokio::test(flavor = "current_thread")]
    async fn a_run_of_versions_up_to_the_tables_line_keeps_the_files_of_its_commits() {
        let dir = std::env::temp_dir().join(format!("siglake-upkeep-test-{}", uuid::Uuid::now_v7().simple()));
        let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
        let pause = || tokio::time::sleep(Duration::from_millis(20));
        let at = |version: u64| dir.join(format!("metadata/v{version}.metadata.json"));
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        for name in ["a", "b", "c", "d", "e", "f"] {
            put(&store, &format!("data/{name}.parquet")).await;
            put(&store, &format!("index/{name}.puffin")).await;
        }
        table.append(&[file(&store, "a", 10)], None).await.unwrap();
        // A second writer has version 2 and is silent, while the table
        // goes on to 5 and the versions before that leave the store.
        let mut silent = Table::open(store.clone(), TableOptions::default()).await.unwrap().unwrap();
        let second = std::fs::read(at(2)).unwrap();
        table.append(&[file(&store, "b", 20)], None).await.unwrap();
        table.append(&[file(&store, "c", 30)], None).await.unwrap();
        pause().await;
        table.expire(unix_ms() as i64).await.unwrap().unwrap();
        pause().await;
        retire(&store, Shape::Otel, Duration::ZERO, false, &mut Report::default()).await.unwrap();
        assert_eq!(iceberg::versions(&store).await.unwrap(), [5]);

        // It commits twice as a writer of 1.0.1 did, at 3 and at 4. Such a
        // writer did not look at the version before: for this one, which
        // does, that version is put back for as long as it commits.
        std::fs::write(at(2), &second).unwrap();
        for (name, rows) in [("d", 40), ("e", 50)] {
            silent.append(&[file(&store, name, rows)], None).await.unwrap();
        }
        std::fs::remove_file(at(2)).unwrap();
        assert_eq!((silent.version(), iceberg::versions(&store).await.unwrap()), (4, vec![3, 4, 5]));

        // The table goes on, and its old versions are retired: 3 into 4,
        // as any version into the next, and 5 and 6. Version 4 stays, at
        // this look and at the next, with the files of both commits.
        table.append(&[file(&store, "f", 60)], None).await.unwrap();
        pause().await;
        table.expire(unix_ms() as i64).await.unwrap().unwrap();
        pause().await;
        for retired in [3, 0] {
            let mut report = Report::default();
            retire(&store, Shape::Otel, Duration::ZERO, false, &mut report).await.unwrap();
            assert_eq!((report.versions_apart, report.versions_retired, iceberg::versions(&store).await.unwrap()), (1, retired, vec![4, 7]));
        }
        assert_eq!(names(&dir, "data"), ["a.parquet", "b.parquet", "c.parquet", "d.parquet", "e.parquet", "f.parquet"]);
        let left = iceberg::version_refs(&store, Shape::Otel, 4, true).await.unwrap().unwrap();
        assert!(!left.partial && ["data/d.parquet", "data/e.parquet"].iter().all(|file| left.objects.keys().any(|path| path.ends_with(file))), "{:?}", left.objects.keys());
        // The table is read at its newest version, where their rows are not.
        let read = iceberg::read_snapshot(&store, Shape::Otel).await.unwrap().unwrap();
        assert_eq!((read.version, read.rows), (7, 120));
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A table kept in a catalog is retired as it was. The catalog says
    /// which version is the table's, no name is given twice there, and no
    /// version lies apart: whatever a version says of the time of the one
    /// it was made from, as another program's may, the old versions go
    /// with their files, and the look for files no version names is made.
    #[tokio::test(flavor = "current_thread")]
    async fn a_table_kept_in_a_catalog_is_retired_whatever_its_versions_say_of_their_times() {
        let dir = std::env::temp_dir().join(format!("siglake-upkeep-test-{}", uuid::Uuid::now_v7().simple()));
        let catalog = crate::catalog::Catalog::for_tests();
        let name = crate::catalog::TableName { namespace: "tests".to_string(), table: format!("t_{}", uuid::Uuid::now_v7().simple()) };
        let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap().in_catalog(catalog.clone(), name.clone());
        let pause = || tokio::time::sleep(Duration::from_millis(20));
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        for name in ["a", "b", "c"] {
            put(&store, &format!("data/{name}.parquet")).await;
            put(&store, &format!("index/{name}.puffin")).await;
            table.append(&[file(&store, name, 10)], None).await.unwrap();
        }
        // An unnamed file from before the table, for the look to find.
        put(&store, "data/nobodys.parquet").await;
        pause().await;
        table.expire(unix_ms() as i64).await.unwrap().unwrap();
        pause().await;
        // Version 3 is made to say another time than version 4 names for
        // the one it was made from.
        let third = names(&dir, "metadata").into_iter().find(|name| name.starts_with("00003-") && name.ends_with(".metadata.json")).unwrap();
        let mut doc: serde_json::Value = serde_json::from_slice(&std::fs::read(dir.join("metadata").join(&third)).unwrap()).unwrap();
        doc["last-updated-ms"] = (doc["last-updated-ms"].as_i64().unwrap() - 3_600_000).into();
        std::fs::write(dir.join("metadata").join(&third), doc.to_string()).unwrap();

        let (mut report, pass) = (Report::default(), UpkeepConfig { keep: Duration::ZERO, interval: Duration::ZERO, orphans_after: Some(Duration::ZERO), retention: None, anothers: false });
        run(&store, Shape::Otel, &pass, false, &mut report).await.unwrap();
        assert_eq!((report.versions_retired, report.versions_apart, report.orphans_not_looked_for, iceberg::versions(&store).await.unwrap()), (4, 0, false, vec![5]));
        assert!(report.orphans >= 1 && names(&dir, "data") == ["a.parquet", "b.parquet", "c.parquet"], "{report:?}");
        assert_eq!(names(&dir, "metadata").into_iter().filter(|name| name.ends_with(".metadata.json")).count(), 1);
        let read = iceberg::read_snapshot(&store, Shape::Otel).await.unwrap().unwrap();
        assert_eq!((read.version, read.rows), (5, 30));
        assert!(catalog.forget(&name).await.unwrap());
        std::fs::remove_dir_all(&dir).ok();
    }

    /// Two versions apart at names side by side, right under the table's
    /// line. One writer that had fallen behind put the first at a freed
    /// name; another, which had the version that name first held, put the
    /// second after it. By their times the first would pass for the
    /// forerunner of the second, and be retired into it with the file it
    /// alone names. The second says when the version it was made from was
    /// written, and the first says another time: both are left, with the
    /// files of both. And no pass looks for files no version names while
    /// they lie there: that look keeps what the lowest name and the newest
    /// name, and would take the second one's file for nobody's.
    #[tokio::test(flavor = "current_thread")]
    async fn two_versions_apart_side_by_side_are_both_left_with_their_files() {
        let dir = std::env::temp_dir().join(format!("siglake-upkeep-test-{}", uuid::Uuid::now_v7().simple()));
        let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
        let pause = || tokio::time::sleep(Duration::from_millis(20));
        let at = |version: u64| dir.join(format!("metadata/v{version}.metadata.json"));
        let opened = || async { Table::open(store.clone(), TableOptions::default()).await.unwrap().unwrap() };
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        for name in ["a", "b", "c", "d", "e", "f"] {
            put(&store, &format!("data/{name}.parquet")).await;
            put(&store, &format!("index/{name}.puffin")).await;
        }
        // One writer has version 2 and another version 3. Both are silent
        // while the table goes on to 5 and the versions before that leave
        // the store.
        table.append(&[file(&store, "a", 10)], None).await.unwrap();
        let (mut one, second) = (opened().await, std::fs::read(at(2)).unwrap());
        table.append(&[file(&store, "b", 20)], None).await.unwrap();
        let (mut other, third) = (opened().await, std::fs::read(at(3)).unwrap());
        table.append(&[file(&store, "c", 30)], None).await.unwrap();
        pause().await;
        table.expire(unix_ms() as i64).await.unwrap().unwrap();
        pause().await;
        retire(&store, Shape::Otel, Duration::ZERO, false, &mut Report::default()).await.unwrap();
        assert_eq!(iceberg::versions(&store).await.unwrap(), [5]);

        // Each commits as a writer of 1.0.1 did, the one at 3 and then the
        // other at 4. Such a writer did not look at the version before:
        // for these, which do, that version is put back while they commit.
        std::fs::write(at(2), &second).unwrap();
        one.append(&[file(&store, "d", 40)], None).await.unwrap();
        std::fs::remove_file(at(2)).unwrap();
        let ones = std::fs::read(at(3)).unwrap();
        pause().await;
        std::fs::write(at(3), &third).unwrap();
        other.append(&[file(&store, "e", 50)], None).await.unwrap();
        std::fs::write(at(3), &ones).unwrap();
        assert_eq!((one.version(), other.version(), iceberg::versions(&store).await.unwrap()), (3, 4, vec![3, 4, 5]));

        // The table goes on, and its old versions are retired: 5 and 6.
        // Versions 3 and 4 stay, at this look and at the next, each with
        // the file of its commit.
        table.append(&[file(&store, "f", 60)], None).await.unwrap();
        pause().await;
        table.expire(unix_ms() as i64).await.unwrap().unwrap();
        pause().await;
        for retired in [2, 0] {
            let mut report = Report::default();
            retire(&store, Shape::Otel, Duration::ZERO, false, &mut report).await.unwrap();
            assert_eq!((report.versions_apart, report.versions_retired, iceberg::versions(&store).await.unwrap()), (2, retired, vec![3, 4, 7]));
        }
        // A whole pass that is told to look for files no version names:
        // it does not, and says so.
        let (mut report, pass) = (Report::default(), UpkeepConfig { keep: Duration::ZERO, interval: Duration::ZERO, orphans_after: Some(Duration::ZERO), retention: None, anothers: false });
        run(&store, Shape::Otel, &pass, false, &mut report).await.unwrap();
        assert_eq!((report.versions_apart, report.orphans_not_looked_for, report.orphans), (2, true, 0));
        assert_eq!(serde_json::to_value(&report).unwrap()["orphans_not_looked_for"], true);
        assert!(serde_json::to_value(Report::default()).unwrap().get("orphans_not_looked_for").is_none());
        assert_eq!(names(&dir, "data"), ["a.parquet", "b.parquet", "c.parquet", "d.parquet", "e.parquet", "f.parquet"]);
        for (version, file) in [(3, "data/d.parquet"), (4, "data/e.parquet")] {
            let left = iceberg::version_refs(&store, Shape::Otel, version, true).await.unwrap().unwrap();
            assert!(!left.partial && left.objects.keys().any(|path| path.ends_with(file)), "{version}: {:?}", left.objects.keys());
        }
        let read = iceberg::read_snapshot(&store, Shape::Otel).await.unwrap().unwrap();
        assert_eq!((read.version, read.rows), (7, 120));
        std::fs::remove_dir_all(&dir).ok();
    }
}
