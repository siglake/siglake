//! `siglake commit-bench`: many writers committing to one table, and nothing
//! else.
//!
//! What stands between the servers that write one table is the table's next
//! version, which one commit gets. How often an attempt at it is lost
//! depends on how many are writing and on how long an attempt takes, not on
//! the rows, so it can be measured without them: here each writer is a task
//! with its own handle on the table and its own connections to the store,
//! committing files that do not exist at the pace a server commits real
//! ones, and putting the files of its earlier commits together as a server's
//! merges do. Sixty writers fit on one machine.
//!
//! With `--aged-files` the table is first given that many files as months
//! of merges leave them, a manifest each, and what a commit, a first read
//! and a plan cost on a table of that age is measured with the rest.

use std::collections::HashSet;
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use clap::Args;
use serde::Serialize;

use crate::aggregates::TableAggregates;
use crate::bench::append_result;
use crate::iceberg::{manifest_writer, ColumnStats, DataFile, IndexFile, Table, TableOptions};
use crate::index::ColumnCounts;
use crate::sink::{SinkSpec, Store};

#[derive(Args, Debug)]
pub struct CommitBenchArgs {
    /// The table's location, s3://bucket/prefix, gs://bucket/prefix or file:///dir: one made for
    /// this, since the files its commits name are not there.
    #[arg(long)]
    pub sink: SinkSpec,
    #[arg(long, default_value = "us-west-2")]
    pub region: String,
    /// Writers committing at once, each as a server would.
    #[arg(long, default_value_t = 8)]
    pub writers: usize,
    /// Seconds a writer waits between its commits.
    #[arg(long, default_value_t = 5.0)]
    pub interval_secs: f64,
    /// Seconds the writers go on for.
    #[arg(long, default_value_t = 60.0)]
    pub seconds: f64,
    /// Files in a commit: what a server at four million rows a second
    /// finishes in five seconds.
    #[arg(long, default_value_t = 36)]
    pub files: u64,
    /// Merges a writer commits for each of its commits of rows, on average.
    #[arg(long, default_value_t = 0.7)]
    pub merges: f64,
    /// Distinct values of the column the aggregates count, which with thirty
    /// minutes of buckets sets the size of the object every commit rewrites.
    #[arg(long, default_value_t = 300)]
    pub aggregate_values: u64,
    /// Seconds a snapshot stays in the metadata after another has taken its place.
    #[arg(long, default_value_t = 60.0)]
    pub keep_secs: f64,
    /// Files the table holds before the writers begin, as months of merges
    /// leave them: fifty million rows each, and each in a manifest of its
    /// own.
    #[arg(long, default_value_t = 0)]
    pub aged_files: u64,
    /// List those files in gathered manifests before the writers begin, as
    /// the table's keeper does at its looks.
    #[arg(long)]
    pub gathered: bool,
    /// Commit as handles did before they looked for other writers' versions first.
    #[arg(long)]
    pub no_look: bool,
    /// Keep to the interval however many attempts are lost, as servers did
    /// before they spaced their commits out on a busy table.
    #[arg(long)]
    pub fixed_pace: bool,
    #[arg(long, default_value_t = 8)]
    pub io_threads: usize,
    #[arg(long, default_value = "")]
    pub label: String,
    #[arg(long)]
    pub out: Option<std::path::PathBuf>,
}

#[derive(Debug, Serialize)]
struct CommitBenchResult {
    label: String,
    table: String,
    /// Where the table's current metadata is kept, when not by the names in
    /// its own directory.
    #[serde(skip_serializing_if = "Option::is_none")]
    catalog: Option<String>,
    writers: usize,
    interval_secs: f64,
    seconds: f64,
    files_per_commit: u64,
    look_first: bool,
    paced: bool,
    /// The wait between a writer's commits: the middle one of all that were
    /// waited, and the longest.
    pace_secs_p50: f64,
    pace_secs_max: f64,
    /// Commits of rows and commits of merges that landed.
    commits: u64,
    merges: u64,
    /// Attempts that found the version taken.
    conflicts: u64,
    conflicts_per_commit: f64,
    /// From a commit's start to its landing, the list of files written.
    commit_ms_p50: f64,
    commit_ms_p90: f64,
    commit_ms_p99: f64,
    commit_ms_max: f64,
    merge_ms_p50: f64,
    merge_ms_p99: f64,
    /// The share of the writers' time spent committing.
    committing_share: f64,
    versions: u64,
    versions_per_s: f64,
    rows: u64,
    metadata_bytes: u64,
    aggregate_bytes: u64,
    failed_merges: u64,
    /// The files the table was given before the writers began, and how long
    /// giving them took.
    aged_files: u64,
    aged_seconds: f64,
    /// How long it took to list them in gathered manifests, where that was
    /// asked.
    gather_seconds: f64,
    /// The table at the end: its manifests and its files.
    manifests: usize,
    files: usize,
    /// What a commit of rows wrote of the whole table, the largest of each:
    /// the manifest list, and the list of files beside it, which is stored
    /// twice.
    list_bytes: u64,
    file_list_bytes: u64,
    /// The time a commit of rows spent on the list of files.
    file_list_ms_p50: f64,
    file_list_ms_max: f64,
    /// Writes of the names every commit writes again that the store would
    /// not take at once and that were put off, see `Store::rewrite`; and
    /// what became of all such writes, with the requests they took.
    rewrites_put_off: u64,
    rewrites: crate::sink::RewriteCounts,
    /// A reader's first read of the table at the end, a handle opened on it
    /// with every manifest's files, as a server starting or a compactor
    /// finding it has them, and one plan of its merges: the middle of five
    /// of each.
    first_read_ms: f64,
    open_ms: f64,
    plan_ms: f64,
}

#[derive(Default)]
struct WriterTally {
    commits: u64,
    merges: u64,
    conflicts: u64,
    commit_ms: Vec<f64>,
    merge_ms: Vec<f64>,
    pace_secs: Vec<f64>,
    rows: u64,
    metadata_bytes: u64,
    aggregate_bytes: u64,
    failed_merges: u64,
    list_bytes: u64,
    file_list_bytes: u64,
    file_list_ms: Vec<f64>,
}

const FILE_ROWS: u64 = 550_000;
/// The rows of a file that a merge of old files made.
const AGED_ROWS: u64 = 50_000_000;
/// The time such a file spans: its rows at 1.5M a second.
const AGED_SPAN_NS: i64 = 33_000_000_000;
const MINUTE_NS: i64 = 60_000_000_000;
const START_NS: i64 = 1_758_585_600_000_000_000;

/// A file that is not there, as a commit names one.
fn file(store: &Store, writer: usize, commit: u64, n: u64, minute: i64) -> DataFile {
    let name = format!("{writer:03}-{commit:06}-{n:03}");
    DataFile {
        path: store.url_for(&format!("data/{name}.parquet")),
        size: 21_000_000,
        rows: FILE_ROWS,
        min_ts_ns: START_NS + minute * MINUTE_NS,
        max_ts_ns: START_NS + (minute + 1) * MINUTE_NS - 1,
        sorted: true,
        day: None,
        stats: None,
        index: Some(IndexFile { path: store.url_for(&format!("index/{name}.puffin")), size: 4_000_000, tail: 0 }),
        index_blob: None,
    }
}

/// A file that is not there, as a merge of old files would have left it:
/// the `n`th before the writers' own in time, with the figures a manifest
/// keeps of each of thirty columns.
fn aged_file(store: &Store, n: u64) -> DataFile {
    let name = format!("m-{n:032x}");
    let min_ts_ns = START_NS - (n as i64 + 1) * AGED_SPAN_NS;
    let columns = 1..=30i32;
    let bound = |n: i64| columns.clone().map(|id| (id, if id % 3 == 0 { format!("value-{n:016x}").into_bytes() } else { n.to_le_bytes().to_vec() })).collect::<Vec<_>>();
    DataFile {
        path: store.url_for(&format!("data/{name}.parquet")),
        size: 2_000_000_000,
        rows: AGED_ROWS,
        min_ts_ns,
        max_ts_ns: min_ts_ns + AGED_SPAN_NS - 1,
        sorted: true,
        day: None,
        stats: Some(ColumnStats {
            sizes: columns.clone().map(|id| (id, 60_000_000 + i64::from(id))).collect(),
            values: columns.clone().map(|id| (id, AGED_ROWS as i64)).collect(),
            nulls: columns.clone().map(|id| (id, i64::from(id % 2) * 1000)).collect(),
            lower: bound(min_ts_ns),
            upper: bound(min_ts_ns + AGED_SPAN_NS - 1),
        }),
        index: Some(IndexFile { path: store.url_for(&format!("index/{name}.puffin")), size: 300_000_000, tail: 65_536 }),
        index_blob: None,
    }
}

/// Give the table `files` such files, twenty thousand a commit and each in
/// a manifest of its own. Says how long that took, and with `gathered` how
/// long it then took to list them in gathered manifests.
async fn age(store: &Store, files: u64, values: u64, gathered: bool) -> Result<(f64, f64)> {
    if files == 0 {
        return Ok((0.0, 0.0));
    }
    let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await?;
    table.write_as(Some("aged"));
    table.manifest_every(1);
    let started = Instant::now();
    let mut done = 0;
    while done < files {
        let count = (files - done).min(20_000);
        let batch: Vec<DataFile> = (done..done + count).map(|n| aged_file(store, n)).collect();
        // With the aggregates the writers' commits go on from.
        table.append(&batch, Some(&delta(count, 0, values))).await?;
        done += count;
    }
    let aged = started.elapsed().as_secs_f64();
    let started = Instant::now();
    // A gathering the store refuses is made again, as a keeper makes it
    // again at its next look: here after ten seconds, and not for ever.
    let mut refused = 0;
    while gathered {
        let commits = crate::upkeep::commits_of(&mut table).await?;
        let settled = crate::merge::settled(commits.clone(), &crate::merge::Policy::default(), crate::merge::newest_ns(&commits), &Default::default());
        match crate::upkeep::gather(&mut table, &commits, settled).await {
            Ok(gathered) if gathered.manifests == 0 => break,
            Ok(_) => {}
            Err(err) if refused < 20 => {
                refused += 1;
                eprintln!("a gathering is made again in ten seconds: {err:#}");
                tokio::time::sleep(Duration::from_secs(10)).await;
            }
            Err(err) => return Err(err),
        }
    }
    Ok((aged, started.elapsed().as_secs_f64()))
}

/// The middle of five timings of `what`, in milliseconds.
async fn middle_ms<F, T>(mut what: impl FnMut() -> F) -> Result<f64>
where
    F: std::future::Future<Output = Result<T>>,
{
    let mut took = Vec::new();
    for _ in 0..5 {
        let started = Instant::now();
        what().await?;
        took.push(started.elapsed().as_secs_f64() * 1e3);
    }
    took.sort_by(f64::total_cmp);
    Ok(took[2])
}

/// The aggregates of `files` files of one minute: every value of the counted
/// column in that minute's bucket.
fn delta(files: u64, minute: i64, values: u64) -> TableAggregates {
    let rows = files * FILE_ROWS;
    let mut counts = ColumnCounts::default();
    for value in 0..values.max(1) {
        counts.values.insert(format!("service-{value:04}"), rows / values.max(1));
    }
    // Whatever the division left goes to the first value, so the counts add up.
    *counts.values.get_mut("service-0000").expect("just inserted") += rows % values.max(1);
    let mut aggregates = TableAggregates { rows, files, ..Default::default() };
    let hour = START_NS + minute * MINUTE_NS - (minute * MINUTE_NS).rem_euclid(aggregates.time_width_ns);
    aggregates.time_buckets.insert(hour, rows);
    aggregates.groups.insert("service_name".to_string(), counts.clone());
    let bucket = START_NS + minute * MINUTE_NS - (minute * MINUTE_NS).rem_euclid(aggregates.time_group_width_ns);
    aggregates.time_groups.entry("service_name".to_string()).or_default().insert(bucket, counts);
    aggregates
}

async fn write(store: Store, args: std::sync::Arc<CommitBenchArgs>, writer: usize, until: Instant) -> Result<WriterTally> {
    let name = format!("w{writer}");
    let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await?;
    table.write_as(Some(&name));
    table.keep_snapshots_for(Some(Duration::from_secs_f64(args.keep_secs)));
    // For a run that is to have versions with no file list: the most files one is written for. A test's alone.
    if let Some(files) = std::env::var("SIGLAKE_BENCH_FILE_LIST_MAX").ok().and_then(|files| files.parse().ok()) {
        table.lists_up_to(files);
    }
    if args.no_look {
        table.never_look();
    }
    let interval = Duration::from_secs_f64(args.interval_secs);
    // Servers do not start together: each writer begins somewhere in the interval.
    let phase = (writer as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 11;
    tokio::time::sleep(interval.mul_f64(phase as f64 / (1u64 << 53) as f64)).await;

    let mut tally = WriterTally::default();
    // The manifests of this writer's merges: not to be merged again.
    let mut merged: HashSet<String> = HashSet::new();
    let mut due = 0.0f64;
    let mut commit = 0u64;
    let mut pace = interval;
    let mut lost = 0u64;
    while Instant::now() < until {
        if !args.fixed_pace {
            pace = crate::commit::next_pace(pace, interval, tally.conflicts - lost);
            lost = tally.conflicts;
        }
        tally.pace_secs.push(pace.as_secs_f64());
        // As a server does: with the commit of rows when it has spaced its
        // commits out, between two of them when it has not.
        let paced = pace > interval;
        let minute = (commit % 30) as i64;
        let files: Vec<DataFile> = (0..args.files).map(|n| file(&store, writer, commit, n, minute)).collect();
        let started = Instant::now();
        let outcome = table.append(&files, Some(&delta(args.files, minute, args.aggregate_values))).await?;
        tally.commit_ms.push(started.elapsed().as_secs_f64() * 1e3);
        tally.commits += 1;
        tally.conflicts += u64::from(outcome.conflicts);
        tally.rows += args.files * FILE_ROWS;
        tally.metadata_bytes = outcome.metadata_bytes;
        tally.aggregate_bytes = outcome.aggregate_bytes;
        tally.list_bytes = tally.list_bytes.max(outcome.list_bytes);
        tally.file_list_bytes = tally.file_list_bytes.max(outcome.file_list_bytes);
        tally.file_list_ms.push(outcome.file_list_ns as f64 / 1e6);
        commit += 1;
        if !paced {
            tokio::time::sleep(pace / 2).await;
        }

        // A merge: the files of this writer's commits since its last one,
        // in a file for every eighteen of them.
        due += args.merges;
        if due >= 1.0 {
            due -= 1.0;
            let own: Vec<_> = table
                .manifests()
                .iter()
                .filter(|m| manifest_writer(&m.path) == Some(name.as_str()) && !merged.contains(&m.path))
                .cloned()
                .collect();
            let mut replaced = Vec::new();
            for manifest in own {
                let files = table.manifest_files(&manifest).await?;
                replaced.push((manifest, files));
            }
            let sources: u64 = replaced.iter().map(|(_, files)| files.len() as u64).sum();
            if sources > 0 {
                let rows: u64 = replaced.iter().flat_map(|(_, files)| files.iter().map(|f| f.rows)).sum();
                let outputs = sources.div_ceil(18);
                let added: Vec<DataFile> = (0..outputs)
                    .map(|n| {
                        let mut file = file(&store, writer, 900_000 + commit, n, minute);
                        file.rows = rows / outputs + if n == 0 { rows % outputs } else { 0 };
                        file
                    })
                    .collect();
                let started = Instant::now();
                match table.replace(&replaced, &added).await {
                    Ok(outcome) => {
                        tally.merge_ms.push(started.elapsed().as_secs_f64() * 1e3);
                        tally.merges += 1;
                        tally.conflicts += u64::from(outcome.conflicts);
                        if let Some(manifest) = table.manifests().iter().find(|m| m.added_snapshot_id == outcome.snapshot_id) {
                            merged.insert(manifest.path.clone());
                        }
                    }
                    Err(err) => {
                        eprintln!("{name}: a merge was not committed: {err:#}");
                        tally.failed_merges += 1;
                    }
                }
            }
        }
        tokio::time::sleep(if paced { pace } else { pace / 2 }).await;
    }
    Ok(tally)
}

pub fn run_commit_bench(args: CommitBenchArgs) -> Result<()> {
    if matches!(args.sink, SinkSpec::Null) {
        bail!("give a real sink, not null");
    }
    let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(args.io_threads.max(1)).enable_all().build()?;
    let args = std::sync::Arc::new(args);
    let started = Instant::now();
    let (tallies, table, catalog, versions, (aged_seconds, gather_seconds), at_end) = rt.block_on(async {
        // The table is there before any writer opens it, so that none of
        // them makes a first version of its own.
        let Some(first) = Store::open(&args.sink, &args.region)? else { bail!("give a real sink, not null") };
        let (aged_seconds, gather_seconds) = age(&first, args.aged_files, args.aggregate_values, args.gathered).await?;
        let table = Table::open_or_create(first.clone(), TableOptions::default()).await?;
        let begun = table.version();
        let until = Instant::now() + Duration::from_secs_f64(args.seconds);
        let mut tasks = Vec::new();
        for writer in 0..args.writers {
            // A store of its own: a server shares its connections with no other.
            let Some(store) = Store::open(&args.sink, &args.region)? else { bail!("give a real sink, not null") };
            // And, where the table is kept in a catalog, a connection of its own to that.
            let store = match store.pointer.clone() {
                Some(pointer) => store.in_catalog(pointer.catalog.another(), pointer.table.clone()),
                None => store,
            };
            tasks.push(tokio::spawn(write(store, args.clone(), writer, until)));
        }
        let mut tallies = Vec::new();
        for task in tasks {
            tallies.push(task.await??);
        }
        let mut table = table;
        table.refresh().await?;
        let catalog = first.pointer.as_ref().map(|pointer| format!("{} as {}", pointer.catalog.place(), pointer.table));
        // The table as the writers left it, to whoever comes to it next.
        let after = Instant::now();
        crate::sink::rewrites_settled().await;
        let shape = TableOptions::default().shape;
        let first_read_ms = middle_ms(|| crate::iceberg::read_snapshot_first(&first, shape)).await?;
        let open_ms = middle_ms(|| async {
            let mut table = Table::open(first.clone(), TableOptions::default()).await?.context("the table is gone")?;
            table.list_files().await
        })
        .await?;
        let listed = table.list_files().await?;
        let commits: Vec<crate::merge::Commit> = table.manifests().iter().cloned().zip(listed).collect();
        let policy = crate::merge::Policy { old_target_rows: 40_000_000, ..Default::default() };
        let plan_ms = middle_ms(|| std::future::ready(Ok(crate::merge::plan(commits.clone(), &policy, crate::merge::Waiting::Wait)))).await?;
        let at_end = (commits.len(), commits.iter().map(|(_, files)| files.len()).sum::<usize>(), first_read_ms, open_ms, plan_ms, after.elapsed().as_secs_f64());
        anyhow::Ok((tallies, first.url.clone(), catalog, table.version() - begun, (aged_seconds, gather_seconds), at_end))
    })?;
    // The writers' time: not the table's ageing before nor the looks after.
    let seconds = started.elapsed().as_secs_f64() - aged_seconds - gather_seconds - at_end.5;

    let mut commit_ms: Vec<f64> = tallies.iter().flat_map(|t| t.commit_ms.iter().copied()).collect();
    let mut merge_ms: Vec<f64> = tallies.iter().flat_map(|t| t.merge_ms.iter().copied()).collect();
    let mut pace_secs: Vec<f64> = tallies.iter().flat_map(|t| t.pace_secs.iter().copied()).collect();
    pace_secs.sort_by(f64::total_cmp);
    commit_ms.sort_by(f64::total_cmp);
    merge_ms.sort_by(f64::total_cmp);
    let mut file_list_ms: Vec<f64> = tallies.iter().flat_map(|t| t.file_list_ms.iter().copied()).collect();
    file_list_ms.sort_by(f64::total_cmp);
    let pct = |sorted: &[f64], p: f64| sorted.get(((sorted.len().max(1) - 1) as f64 * p) as usize).copied().unwrap_or(0.0);
    let (commits, merges) = (tallies.iter().map(|t| t.commits).sum::<u64>(), tallies.iter().map(|t| t.merges).sum::<u64>());
    let conflicts: u64 = tallies.iter().map(|t| t.conflicts).sum();
    let spent: f64 = commit_ms.iter().chain(merge_ms.iter()).sum::<f64>() / 1e3;
    let result = CommitBenchResult {
        label: args.label.clone(),
        table,
        catalog,
        writers: args.writers,
        interval_secs: args.interval_secs,
        seconds,
        files_per_commit: args.files,
        look_first: !args.no_look,
        paced: !args.fixed_pace,
        pace_secs_p50: pct(&pace_secs, 0.5),
        pace_secs_max: pace_secs.last().copied().unwrap_or(0.0),
        commits,
        merges,
        conflicts,
        conflicts_per_commit: conflicts as f64 / (commits + merges).max(1) as f64,
        commit_ms_p50: pct(&commit_ms, 0.5),
        commit_ms_p90: pct(&commit_ms, 0.9),
        commit_ms_p99: pct(&commit_ms, 0.99),
        commit_ms_max: commit_ms.last().copied().unwrap_or(0.0),
        merge_ms_p50: pct(&merge_ms, 0.5),
        merge_ms_p99: pct(&merge_ms, 0.99),
        committing_share: spent / (seconds * args.writers.max(1) as f64),
        versions,
        versions_per_s: versions as f64 / seconds,
        rows: tallies.iter().map(|t| t.rows).sum(),
        metadata_bytes: tallies.iter().map(|t| t.metadata_bytes).max().unwrap_or(0),
        aggregate_bytes: tallies.iter().map(|t| t.aggregate_bytes).max().unwrap_or(0),
        failed_merges: tallies.iter().map(|t| t.failed_merges).sum(),
        aged_files: args.aged_files,
        aged_seconds,
        gather_seconds,
        manifests: at_end.0,
        files: at_end.1,
        list_bytes: tallies.iter().map(|t| t.list_bytes).max().unwrap_or(0),
        file_list_bytes: tallies.iter().map(|t| t.file_list_bytes).max().unwrap_or(0),
        file_list_ms_p50: pct(&file_list_ms, 0.5),
        file_list_ms_max: file_list_ms.last().copied().unwrap_or(0.0),
        rewrites_put_off: crate::sink::rewrites_put_off(),
        rewrites: crate::sink::rewrites_counted(),
        first_read_ms: at_end.2,
        open_ms: at_end.3,
        plan_ms: at_end.4,
    };
    append_result(&args.out, &result)
}
