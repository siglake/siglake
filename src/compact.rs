//! Compaction as a service of its own.
//!
//! A server that ingests merges the commits it has just made, whose bytes
//! it still holds. The rest of what is done to a table once its rows are in
//! it needs nothing of ingest: putting the files of days long past together
//! again, merging what a writer that left had waiting, taking old versions
//! and the files they alone named out of the store, letting go of the rows
//! past the table's retention. `siglake compact` does those for one table
//! from a machine of its own, so that ingest and compaction are each given
//! machines by their own measure. Quickwit's standalone compactor is the
//! same division. The servers that write a table which has a compactor are
//! started with `--compactor`.
//!
//! One compactor works on a table at a time. The table names it, as it
//! names the server that keeps it where there is none
//! ([`Table::keep_as`]): a second compactor started on the table waits, and
//! takes over when the first, told to stop, has given the table up
//! ([`Table::let_go`]), or when the name of one that was stopped without
//! the chance has run out. Two that work on it for a moment, at the
//! change, do each other no harm: the table takes the first merge of a
//! commit and refuses the second.
//!
//! How much it has before it is two numbers of `GET /metrics`: the rows of
//! the merges that are due and not at work, whether not begun at its last
//! look or begun and waiting for a place (`siglake_old_rows_waiting`), and
//! the rows of the merges under way, those waiting for a place among them
//! (`siglake_merge_rows_under_way`).
//!
//! Told a namespace of a catalog in place of a table (`--namespace`), or
//! every namespace (`--all-namespaces`), it does the same for every table
//! the catalog keeps under it, those made after it began among them: it
//! asks the catalog for the tables every few seconds and begins on each it
//! has not yet met.
//! Each table is kept, looked at and given up apart, as by a compactor of
//! its own. The merges of all of them take their places from the same few,
//! and what their merges of old files need is counted together, so the
//! compactor of a namespace builds no more at once, and needs no more
//! memory for it, than the compactor of one table. The two numbers above
//! are then of all its tables together.
//!
//! Several such compactors share the tables. Each says in the catalog
//! which namespaces it is at work on, and says it again every few seconds;
//! each takes the tables that are its own by a rendezvous hash of its name
//! and the table's among the compactors at work on the table's namespace
//! ([`owner`]), so that all of them deal the tables the same way with
//! nothing between them but the catalog. One told a namespace and one told
//! every namespace share that namespace's tables, and no others.
//! When a compactor comes, the others hand it its tables: the work on such
//! a table begins no more merges, gives up those that wait for a place,
//! ends when those at work have, and gives the table up. When one leaves, it takes its name off the list and
//! the others have its tables at their next ask; when one is gone without
//! the chance, they have them once its time on the list and its tables'
//! names for it have run out. So compaction is given more machines when
//! the rows waiting to be merged say so, as ingest and asking are by their
//! own measures.

use std::convert::Infallible;
use std::io::Write;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use bytes::Bytes;
use http_body_util::Full;
use hyper::header::{HeaderValue, CONTENT_TYPE};
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use serde_json::json;
use tokio::task::JoinHandle;

use crate::batch::{Partition, Shape};
use crate::iceberg::{writer_name, SetBack, Table, TableOptions};
use crate::merge::Policy;
use crate::catalog::{Catalog, TableName};
use crate::merger::{MergeConfig, Merger, Owed, Places, Scope};
use crate::metrics::{memory_bytes, prometheus, unix_ms, Metrics, Part};
use crate::sink::{SinkSpec, Store};
use crate::upkeep::UpkeepConfig;

/// Which merges are a compactor's work.
#[derive(clap::ValueEnum, Debug, Clone, Copy, PartialEq, Eq)]
pub enum Take {
    /// Those of files of days long past, and of what writers that have
    /// left had waiting: the table's servers merge their own fresh commits.
    Old,
    /// All of them: the table's servers merge nothing (`--merge=false`).
    All,
}

#[derive(clap::Args, Debug, Clone)]
pub struct CompactArgs {
    /// The table: file:///dir, s3://bucket/prefix or gs://bucket/prefix.
    #[arg(long, required_unless_present_any = ["namespaces", "all_namespaces"])]
    pub table: Option<SinkSpec>,
    /// In place of one table: every table the catalog (SIGLAKE_CATALOG)
    /// keeps under this namespace, those made after the compactor began
    /// among them. Each is taken as its metadata says it is, whatever
    /// `--shape` and `--partition` say. Repeatable.
    #[arg(long = "namespace", conflicts_with = "table")]
    pub namespaces: Vec<String>,
    /// In place of one table: every table of every namespace the catalog
    /// has, namespaces that come later among them. What the compactor
    /// beside servers that make a table in whatever namespace a request
    /// names is told.
    #[arg(long, conflicts_with_all = ["table", "namespaces"])]
    pub all_namespaces: bool,
    /// With `--namespace`: seconds between asks of the catalog for tables
    /// the compactor has not begun on.
    #[arg(long, default_value_t = 15.0)]
    pub find_secs: f64,
    #[arg(long, default_value = "us-west-2")]
    pub region: String,
    #[arg(long, default_value = "otel")]
    pub shape: Shape,
    #[arg(long, default_value = "none")]
    pub partition: Partition,
    /// This compactor's name among the table's writers: the commits of the
    /// files it makes bear it, and the table names it while it works. The
    /// host's name and `-compact` when not given.
    #[arg(long)]
    pub name: Option<String>,
    /// Which merges are its work: `old`, beside servers started with
    /// `--compactor`, or `all`, beside servers that merge nothing.
    #[arg(long, default_value = "old")]
    pub take: Take,
    /// Rows a merged file aims for.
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
    #[arg(long, default_value_t = 40_000_000)]
    pub old_target_rows: u64,
    /// The most stored bytes the sources of one merged file come to, in
    /// GiB, their indexes not counted: a merge stops short of it, and a
    /// file of half as much or more is left as it is, whatever its rows.
    /// Zero for no bound. Rows of a few hundred bytes never meet it; very
    /// wide rows are left in more, smaller files than the targets in rows
    /// ask for.
    #[arg(long, alias = "merge-max-file-gib", default_value_t = 128.0)]
    pub max_file_gib: f64,
    #[arg(long, default_value_t = 86_400.0)]
    pub old_after_secs: f64,
    /// Late rows are folded into their days: a file of late rows of
    /// several days is written again once it is not small, or is old,
    /// each day's rows to files of their own, and a day's late rows are
    /// then merged with one another only (`siglake serve --help`,
    /// `--merge-fold-late`). The files are written as the table's servers
    /// write theirs by default, with what the table says its indexes hold;
    /// a table that does not say is left as it is. On unless
    /// `--fold-late=false`, in a table with enough late rows a day
    /// (`--fold-day-rows`).
    #[arg(long, default_value_t = true, num_args = 0..=1, default_missing_value = "true", action = clap::ArgAction::Set, overrides_with = "fold_late")]
    pub fold_late: bool,
    /// The late rows a day a table is to hold before its late rows are
    /// folded into their days (`siglake serve --help`,
    /// `--merge-fold-day-rows`). 0 folds whatever the table holds.
    #[arg(long, default_value_t = 2_500_000)]
    pub fold_day_rows: u64,
    /// Merged files of fresh commits being built at once: each takes a
    /// processor while its index is merged. Half the machine's processors
    /// when not given.
    #[arg(long)]
    pub jobs: Option<usize>,
    /// Merges of old files under way at once, at most. Half the machine's
    /// processors when not given.
    #[arg(long)]
    pub old_jobs: Option<usize>,
    /// The share of the machine's memory the merges of old files under way
    /// may need together, at twice their sources' bytes each. The first
    /// begins whatever it needs.
    #[arg(long, default_value_t = 0.5)]
    pub memory_share: f64,
    /// Source files being fetched at once, for each merge.
    #[arg(long, default_value_t = 16)]
    pub fetches: usize,
    /// Seconds after a writer's last commit at which it is taken for gone
    /// and what it had waiting is merged. Zero never takes it.
    #[arg(long, default_value_t = 1800.0)]
    pub left_secs: f64,
    /// With `--take all`: after this many seconds without a new version of
    /// the table, the commits the policy would have wait for more are
    /// merged as well. Zero never does it.
    #[arg(long, default_value_t = 30.0)]
    pub quiet_secs: f64,
    /// Seconds between looks at the table for what is due.
    #[arg(long, default_value_t = 5.0)]
    pub look_secs: f64,
    /// Seconds the table names this compactor for, renewed at half: how
    /// long a table whose compactor is gone waits for another to take over.
    #[arg(long, default_value_t = 120.0)]
    pub lease_secs: f64,
    /// Take old versions of the table out of the store as it goes. On
    /// unless `--upkeep=false`.
    #[arg(long, default_value_t = true, num_args = 0..=1, default_missing_value = "true", action = clap::ArgAction::Set, overrides_with = "upkeep")]
    pub upkeep: bool,
    /// Seconds a version of the table is kept after another has taken its
    /// place.
    #[arg(long, default_value_t = 1920.0)]
    pub upkeep_keep_secs: f64,
    /// Seconds between looks over the store.
    #[arg(long, default_value_t = 600.0)]
    pub upkeep_interval_secs: f64,
    /// Files no version of the table names are deleted once they are this
    /// many seconds older than the oldest version kept. Zero leaves them.
    /// It is to be longer than any merge or fold takes, whose files are
    /// stored before the commit that names them: one that took longer would
    /// put files in the table that are gone.
    #[arg(long, default_value_t = 86_400.0)]
    pub upkeep_orphan_secs: f64,
    /// Seconds the table keeps a row, by the row's own time. Zero keeps
    /// every row.
    #[arg(long, default_value_t = 0.0)]
    pub retention_secs: f64,
    /// Leave the per-column figures of merged files out of the manifests.
    #[arg(long)]
    pub no_column_stats: bool,
    /// Where `GET /metrics` (Prometheus text), `/stats` (JSON) and
    /// `/healthz` are answered. Nowhere when not given.
    #[arg(long)]
    pub listen: Option<SocketAddr>,
    /// Append the counters to this file every second, a JSON line each.
    #[arg(long)]
    pub stats_log: Option<PathBuf>,
    /// Threads for the work and the I/O.
    #[arg(long)]
    pub threads: Option<usize>,
    /// Stop once this many seconds have passed with no new version of the
    /// table from another writer, no merge ended and nothing due: for a
    /// measurement. Without it the compactor runs until it is told to stop.
    /// A merge that failed and waits to be made again is due, however long
    /// its wait. Once every such merge has failed five times running in
    /// the same way the compactor stops all the same: its report names
    /// them (`merges_owed`), with the way of each, and its status is not
    /// zero. A store that pushes back (it has too much, fails on its own
    /// side or gives no answer) is one such way: one that does so through
    /// five tries running of every merge owed ends the compactor too. A
    /// compactor that no longer keeps its table owes nothing.
    #[arg(long)]
    pub until_idle_secs: Option<f64>,
}

impl CompactArgs {
    /// What the compactor's merges are planned by, as its flags say.
    fn policy(&self) -> Policy {
        Policy {
            target_rows: self.target_rows,
            merge_factor: self.merge_factor,
            max_merge_factor: self.max_merge_factor,
            min_level_rows: self.min_level_rows,
            old_target_rows: self.old_target_rows,
            old_after_ns: (self.old_after_secs * 1e9) as i64,
            fold_late: self.fold_late,
            max_file_bytes: Policy::bytes_of_gib(self.max_file_gib),
        }
    }
}

impl CompactArgs {
    /// The name this compactor writes the table under.
    pub fn compactor_name(&self) -> String {
        let given = self.name.as_deref().and_then(writer_name);
        let host = || writer_name(&format!("{}-compact", crate::engine::host_name()?.split('.').next()?));
        given.or_else(host).unwrap_or_else(|| format!("compact-{}", uuid::Uuid::now_v7().simple()))
    }
}

pub fn run_compact(args: CompactArgs) -> Result<()> {
    let mut runtime = tokio::runtime::Builder::new_multi_thread();
    if let Some(threads) = args.threads {
        runtime.worker_threads(threads.max(1));
    }
    let runtime = runtime.enable_all().build()?;
    let metrics = Arc::new(Metrics::default());
    if let Some(path) = &args.stats_log {
        let mut log = std::fs::OpenOptions::new().create(true).append(true).open(path)?;
        let metrics = metrics.clone();
        std::thread::Builder::new().name("stats".into()).spawn(move || loop {
            std::thread::sleep(Duration::from_secs(1));
            if serde_json::to_writer(&mut log, &metrics.snapshot()).is_err() || log.write_all(b"\n").is_err() {
                break;
            }
        })?;
    }
    let report = runtime.block_on(async {
        if let Some(addr) = args.listen {
            let listener = tokio::net::TcpListener::bind(addr).await?;
            tokio::spawn(answer(listener, metrics.clone()));
        }
        let table = match &args.table {
            Some(table) => Some(Store::open(table, &args.region)?.context("give the table's location, not null")?),
            None => None,
        };
        compact_command(table, &args, metrics).await
    })?;
    println!("{report}");
    // One that stopped by itself with merges owed says so by its status.
    if report["ended_owing"].as_bool() == Some(true) {
        let owed = report["merges_owed"].as_array().map_or(0, Vec::len);
        bail!("the compactor stops with {owed} merges owed that failed {} times or more running in the same way: its report names them (merges_owed)", crate::merger::ALIKE_PLAIN);
    }
    Ok(())
}

/// What the compactor's process has done so far, for its report.
fn done(metrics: &Metrics) -> serde_json::Map<String, serde_json::Value> {
    let count = |counter: &std::sync::atomic::AtomicU64| json!(counter.load(Relaxed));
    let all = [
        ("merges", count(&metrics.merges)),
        ("rows_merged", count(&metrics.rows_merged)),
        ("old_merges", count(&metrics.old_merges)),
        ("old_rows_merged", count(&metrics.old_rows_merged)),
        ("old_source_files", count(&metrics.old_source_files)),
        ("left_merges", count(&metrics.left_merges)),
        ("merge_commits", count(&metrics.merge_commits)),
        ("merge_failures", count(&metrics.merge_failures)),
        ("merges_overtaken", count(&metrics.merges_overtaken)),
        ("merges_bound_by_bytes", count(&metrics.merges_bound_by_bytes)),
        ("merges_refused_for_positions", count(&metrics.merges_refused_for_positions)),
        ("commit_conflicts", count(&metrics.commit_conflicts)),
        ("upkeep_runs", count(&metrics.upkeep_runs)),
        ("upkeep_objects", count(&metrics.upkeep_objects)),
        ("retention_rows", count(&metrics.retention_rows)),
        ("retention_files", count(&metrics.retention_files)),
        ("gather_commits", count(&metrics.gather_commits)),
        ("gather_manifests", count(&metrics.gather_manifests)),
        ("gather_files", count(&metrics.gather_files)),
        ("folds", count(&metrics.folds)),
        ("fold_rows", count(&metrics.fold_rows)),
        ("fold_files", count(&metrics.fold_files)),
        ("folds_left", count(&metrics.folds_left)),
    ];
    all.into_iter().map(|(name, value)| (name.to_string(), value)).collect()
}

/// The compactor, of `compactors`, whose work the table `table` is: the one
/// whose name and the table's make the largest number together, which is
/// rendezvous hashing. Every compactor that knows the same names says the
/// same; when one comes or goes, the only tables that change hands are
/// those it takes or leaves.
pub fn owner<'a>(table: &TableName, compactors: &'a [String]) -> Option<&'a str> {
    let weight = |compactor: &str| {
        // FNV-1a over the two names, then the bits stirred (splitmix64):
        // the same on every machine and in every version.
        let mut hash = 0xcbf2_9ce4_8422_2325u64;
        for byte in compactor.bytes().chain([0]).chain(table.namespace.bytes()).chain([0]).chain(table.table.bytes()) {
            hash = (hash ^ byte as u64).wrapping_mul(0x0000_0100_0000_01b3);
        }
        hash = (hash ^ (hash >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        hash = (hash ^ (hash >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        hash ^ (hash >> 31)
    };
    compactors.iter().max_by(|a, b| (weight(a), a.as_str()).cmp(&(weight(b), b.as_str()))).map(String::as_str)
}

/// The compactors, of those `at_work` as the catalog lists them, that the
/// tables of `namespace` are dealt among: those told the namespace, and
/// those told every namespace.
fn sharing(at_work: &[(String, String)], namespace: &str) -> Vec<String> {
    let mut all: Vec<String> = at_work.iter().filter(|(_, of)| of.is_empty() || of == namespace).map(|(compactor, _)| compactor.clone()).collect();
    all.sort();
    all.dedup();
    all
}

/// What a compactor says of what it could not ask or read: once, and then
/// once a minute while that lasts, however often it looks. A catalog away
/// for an hour is asked thousands of times, for each table.
#[derive(Default)]
struct Unasked(Option<Instant>);

impl Unasked {
    fn due(&self) -> bool {
        self.0.is_none_or(|at| at.elapsed() >= Duration::from_secs(60))
    }

    fn say(&mut self, what: std::fmt::Arguments<'_>, err: &anyhow::Error) {
        if self.due() {
            let line = format!("{what}, and that is tried again at each look: {err:#}");
            #[cfg(test)]
            tests::SAID.lock().expect("what was said").push(line.clone());
            eprintln!("{line}");
            self.0 = Some(Instant::now());
        }
    }

    /// It went well: whether anything had been said since it last did.
    fn well(&mut self) -> bool {
        self.0.take().is_some()
    }
}

/// The tables a compactor of namespaces works on.
#[derive(Default)]
struct Works {
    working: tokio::task::JoinSet<Result<serde_json::Value>>,
    /// Each table begun on, with what tells its work to hand the table
    /// over, and each task's table.
    begun: std::collections::HashMap<TableName, tokio::sync::watch::Sender<bool>>,
    of_task: std::collections::HashMap<tokio::task::Id, TableName>,
    /// The tables whose work has been told to, each with the compactor the
    /// table goes to.
    handing: std::collections::HashMap<TableName, String>,
    /// Whether it has ever begun on one, what each table's work said when
    /// it ended, and how many ended with a failure.
    ever: bool,
    reports: Vec<serde_json::Value>,
    failures: u64,
}

impl Works {
    /// Take note of a table's work having ended. One that ended with a
    /// failure is begun on again at the next ask, and so is one handed to
    /// another compactor if it should be this one's again; one that ended
    /// as it was told to by a signal, or for want of anything to do, is
    /// not.
    fn ended(&mut self, task: std::result::Result<(tokio::task::Id, Result<serde_json::Value>), tokio::task::JoinError>, name: &str) {
        let (id, said) = match task {
            Ok((id, report)) => (id, report),
            Err(err) => (err.id(), Err(anyhow::anyhow!(err))),
        };
        let Some(table) = self.of_task.remove(&id) else { return };
        let handed = self.handing.remove(&table);
        match said {
            Ok(mut report) => {
                report["name"] = json!(table.to_string());
                if let Some(to) = handed {
                    eprintln!("compactor {name} has handed the table {table} to compactor {to}");
                    report["handed_to"] = json!(to);
                    self.begun.remove(&table);
                }
                self.reports.push(report);
            }
            Err(err) => {
                eprintln!("compactor {name} stopped work on the table {table} and will begin on it again: {err:#}");
                self.begun.remove(&table);
                self.failures += 1;
            }
        }
    }
}

/// Keep the tables the catalog has under the namespaces of `args`
/// compacted until told to stop: those there now, and those it finds at a
/// later ask. Where several compactors are at work on the catalog, each
/// takes the tables that are its own by [`owner`] and hands over those that
/// are another's now. Returns what was done, as a line of JSON, with a
/// line for each table in it.
pub async fn compact_namespaces(catalog: Arc<Catalog>, args: &CompactArgs, metrics: Arc<Metrics>) -> Result<serde_json::Value> {
    let started = Instant::now();
    let name = args.compactor_name();
    let find = Duration::from_secs_f64(args.find_secs.max(0.05));
    // How long the others take this compactor to be at work after it last
    // said so: as long as a table names its compactor for.
    let lease = Duration::from_secs_f64(args.lease_secs).max(find * 4);
    let half = std::thread::available_parallelism().map_or(1, |n| n.get() / 2).max(1);
    let places = Places::new(args.jobs.unwrap_or(half), args.old_jobs.unwrap_or(half));
    let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let of = if args.all_namespaces { "every namespace".to_string() } else { format!("the namespaces {}", args.namespaces.join(", ")) };
    eprintln!("compactor {name} of {of} in the catalog at {}", catalog.place());

    let mut works = Works::default();
    // What this compactor is told, as the catalog lists it, and the
    // compactors at work as the catalog last said: this one alone until it
    // has.
    let told: &[String] = if args.all_namespaces { &[] } else { &args.namespaces };
    let mut at_work: Vec<(String, String)> = if told.is_empty() { vec![(name.clone(), String::new())] } else { told.iter().map(|namespace| (name.clone(), namespace.clone())).collect() };
    let mut asks = 0u64;
    let mut unasked = Unasked::default();
    loop {
        asks += 1;
        match catalog.compactors(&name, told, lease.as_millis() as i64).await {
            Ok(now) => {
                if unasked.well() {
                    eprintln!("the catalog answers again");
                }
                if now != at_work {
                    let said: Vec<String> = now.iter().map(|(compactor, of)| format!("{compactor} of {}", if of.is_empty() { "every namespace" } else { of })).collect();
                    eprintln!("compactor {name} finds at work: {}", said.join(", "));
                }
                at_work = now;
            }
            Err(err) => unasked.say(format_args!("the catalog could not be asked for its compactors"), &err),
        }
        let namespaces = match args.all_namespaces {
            true => catalog.namespaces().await.unwrap_or_else(|err| {
                unasked.say(format_args!("the catalog could not be asked for its namespaces"), &err);
                Vec::new()
            }),
            false => args.namespaces.clone(),
        };
        for namespace in &namespaces {
            let tables = match catalog.tables(namespace).await {
                Ok(tables) => tables,
                Err(err) => {
                    unasked.say(format_args!("the catalog could not be asked for the tables of {namespace}"), &err);
                    continue;
                }
            };
            let compactors = sharing(&at_work, namespace);
            for (table, metadata) in tables {
                let whose = owner(&table, &compactors).unwrap_or(&name);
                if let Some(hand_over) = works.begun.get(&table) {
                    // Another's now: its work here ends once the merges it
                    // has under way have, and the table is given up.
                    if whose != name && !works.handing.contains_key(&table) {
                        let _ = hand_over.send(true);
                        works.handing.insert(table, whose.to_string());
                    }
                    continue;
                }
                if whose != name {
                    continue;
                }
                let found = async {
                    let location = crate::catalog::location_of(&metadata).with_context(|| format!("the catalog names {metadata}, which is under no table's metadata/"))?;
                    let spec: SinkSpec = location.parse()?;
                    let store = Store::open(&spec, &args.region)?.context("a table is at a location")?.in_catalog(catalog.clone(), table.clone());
                    let kind = crate::iceberg::kind_kept(&store).await?;
                    anyhow::Ok(kind.map(|(shape, partition)| (store, shape, partition)))
                };
                match found.await {
                    Ok(Some((store, shape, partition))) => {
                        eprintln!("compactor {name} found the {shape} table {table} at {}", store.url);
                        let (hand_over, told) = tokio::sync::watch::channel(false);
                        let (args, metrics, places) = (args.clone(), metrics.clone(), places.clone());
                        let task = works.working.spawn(async move { compact_table(store, &args, shape, partition, Some(&places), Some(told), metrics).await });
                        works.of_task.insert(task.id(), table.clone());
                        works.begun.insert(table, hand_over);
                        works.ever = true;
                    }
                    // Forgotten between the two asks.
                    Ok(None) => {}
                    Err(err) => eprintln!("compactor {name} leaves the table {table} alone for now: {err:#}"),
                }
            }
        }
        metrics.compactor_tables.store(works.begun.len() as u64, Relaxed);
        // For a measurement: every table's work has ended for want of
        // anything to do, or there was never a table.
        if let Some(idle) = args.until_idle_secs {
            if works.working.is_empty() && (works.ever || started.elapsed().as_secs_f64() >= idle) {
                break;
            }
        }
        tokio::select! {
            Some(task) = works.working.join_next_with_id(), if !works.working.is_empty() => works.ended(task, &name),
            _ = tokio::time::sleep(find) => {}
            _ = tokio::signal::ctrl_c() => break,
            _ = sigterm.recv() => break,
        }
    }
    // Told to stop, as the work on every table was by the same signal:
    // each finishes the merges of fresh commits it has under way and gives
    // its table up. The others then have this one's tables at their next
    // ask.
    while let Some(task) = works.working.join_next_with_id().await {
        works.ended(task, &name);
    }
    if let Err(err) = catalog.compactor_gone(&name).await {
        eprintln!("the catalog lists compactor {name} until its time runs out: {err:#}");
    }
    metrics.compactor_tables.store(0, Relaxed);
    let mut reports = std::mem::take(&mut works.reports);
    reports.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
    let mut report = serde_json::Map::new();
    report.insert("compactor".into(), json!(name));
    report.insert("namespaces".into(), if args.all_namespaces { json!("all") } else { json!(args.namespaces) });
    report.insert("take".into(), json!(format!("{:?}", args.take).to_lowercase()));
    report.insert("seconds".into(), json!((started.elapsed().as_secs_f64() * 1000.0).round() / 1000.0));
    report.insert("asks".into(), json!(asks));
    let mut compactors: Vec<&String> = at_work.iter().map(|(compactor, _)| compactor).collect();
    compactors.dedup();
    report.insert("compactors".into(), json!(compactors));
    report.insert("tables".into(), json!(reports.iter().filter(|table| table.get("handed_to").is_none()).count()));
    report.insert("tables_handed_over".into(), json!(reports.iter().filter(|table| table.get("handed_to").is_some()).count()));
    report.insert("table_failures".into(), json!(works.failures));
    report.insert("rows".into(), json!(reports.iter().filter(|table| table.get("handed_to").is_none()).filter_map(|table| table["rows"].as_u64()).sum::<u64>()));
    report.extend(done(&metrics));
    // What each table was still owed when its work ended: the merges that
    // had failed and not gone through since, each with its table's name.
    report.insert("merges_waiting_after_failure".into(), json!(reports.iter().filter_map(|table| table["merges_waiting_after_failure"].as_u64()).sum::<u64>()));
    let owed: Vec<serde_json::Value> = reports
        .iter()
        .flat_map(|table| {
            table["merges_owed"].as_array().into_iter().flatten().map(|owed| {
                let mut owed = owed.clone();
                owed["table"] = table["name"].clone();
                owed
            })
        })
        .collect();
    report.insert("merges_owed".into(), json!(owed));
    report.insert("ended_owing".into(), json!(reports.iter().any(|table| table["ended_owing"].as_bool() == Some(true))));
    report.insert("of_tables".into(), json!(reports));
    Ok(report.into())
}

/// Keep the table at `store` compacted until told to stop. Returns what
/// was done, as a line of JSON.
pub async fn compact(store: Store, args: &CompactArgs, metrics: Arc<Metrics>) -> Result<serde_json::Value> {
    let mut report = compact_table(store, args, args.shape, args.partition, None, None, metrics.clone()).await?;
    if let Some(report) = report.as_object_mut() {
        report.extend(done(&metrics));
    }
    Ok(report)
}

/// One table's part of the tables its compactor keeps, out of the count
/// when the work on the table ends, however it ends.
struct Kept(Part, Arc<Metrics>);

impl Kept {
    fn set(&self, keeps: bool) {
        self.0.set(&self.1.compactor_tables_kept, keeps as u64);
    }
}

impl Drop for Kept {
    fn drop(&mut self) {
        self.set(false);
    }
}

/// Ends when `hand_over` says the table is another compactor's now; never
/// where there is nothing to say so.
async fn told(hand_over: &mut Option<tokio::sync::watch::Receiver<bool>>) {
    match hand_over {
        Some(hand_over) => {
            while !*hand_over.borrow_and_update() {
                if hand_over.changed().await.is_err() {
                    std::future::pending::<()>().await;
                }
            }
        }
        None => std::future::pending().await,
    }
}

/// The same for one table of several: of `shape` and divided as
/// `partition` says, its merges taking their places from `places`. When
/// `hand_over` says the table is another compactor's now, it begins no
/// more merges, ends when those under way have, and gives the table up.
/// What it returns is of the table alone.
async fn compact_table(
    store: Store,
    args: &CompactArgs,
    shape: Shape,
    partition: Partition,
    places: Option<&Places>,
    mut hand_over: Option<tokio::sync::watch::Receiver<bool>>,
    metrics: Arc<Metrics>,
) -> Result<serde_json::Value> {
    let started = Instant::now();
    let name = args.compactor_name();
    let look = Duration::from_secs_f64(args.look_secs.max(0.05));
    let lease = Duration::from_secs_f64(args.lease_secs).max(look * 4);
    let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    // How the table is called in what is said of it: by its name where a
    // compactor has several.
    let called = match (places, &store.pointer) {
        (Some(_), Some(pointer)) => format!(" {}", pointer.table),
        _ => String::new(),
    };

    // The table is its first writer's to make.
    let options = TableOptions { shape, partition, ..Default::default() };
    let mut unopened = Unasked::default();
    let mut table = loop {
        match Table::open(store.clone(), options).await {
            Ok(Some(table)) => break table,
            // Not one that is still to be made, where its files are there.
            Ok(None) if unopened.due() => match Table::not_in_catalog(&store).await {
                Ok(Some(old)) => unopened.say(format_args!("the table{called} has no compactor"), &old.into()),
                Ok(None) => unopened.0 = Some(Instant::now()),
                Err(err) => unopened.say(format_args!("the table{called} has no compactor"), &err),
            },
            Ok(None) => {}
            Err(err) if crate::catalog::waited_out(&err) || err.is::<SetBack>() => unopened.say(format_args!("the table{called} could not be opened"), &err),
            Err(err) => return Err(err),
        }
        tokio::select! {
            _ = tokio::time::sleep(look) => {}
            _ = tokio::signal::ctrl_c() => return Ok(json!({"table": store.url, "compactor": name, "found": false})),
            _ = sigterm.recv() => return Ok(json!({"table": store.url, "compactor": name, "found": false})),
        }
    };
    let upkeep = args.upkeep.then(|| UpkeepConfig {
        keep: Duration::from_secs_f64(args.upkeep_keep_secs),
        interval: Duration::from_secs_f64(args.upkeep_interval_secs),
        orphans_after: (args.upkeep_orphan_secs > 0.0).then(|| Duration::from_secs_f64(args.upkeep_orphan_secs)),
        retention: (args.retention_secs > 0.0).then(|| Duration::from_secs_f64(args.retention_secs)),
        anothers: false,
    });
    table.keep_snapshots_for(upkeep.as_ref().map(|upkeep| upkeep.keep));
    table.write_as(Some(&name));

    let half = std::thread::available_parallelism().map_or(1, |n| n.get() / 2).max(1);
    let scope = match args.take {
        Take::Old => Scope::Old,
        Take::All => Scope::All,
    };
    let quiet = (scope == Scope::All && args.quiet_secs > 0.0).then(|| Duration::from_secs_f64(args.quiet_secs));
    let cfg = MergeConfig {
        policy: args.policy(),
        jobs: args.jobs.unwrap_or(half).max(1),
        old_jobs: args.old_jobs.unwrap_or(half).max(1),
        fetches: args.fetches.max(1),
        keep_bytes: 0,
        left_after: (args.left_secs > 0.0).then(|| Duration::from_secs_f64(args.left_secs)),
        quiet,
        runtime: tokio::runtime::Handle::current(),
        // Rows are written again as a server writes them where nobody
        // said otherwise: in the order `siglake serve` puts them by default.
        fold: table.index_said().filter(|_| args.fold_late).map(|index| crate::fold::Fold {
            index,
            parquet: crate::parquet_out::ParquetOptions {
                record_map_pages: index.attributes_of() != crate::index::Attributes::Resource,
                order: crate::parquet_out::RowOrder::UNSAID,
                ..Default::default()
            },
            day_rows: args.fold_day_rows,
            room: crate::fold::room(),
        }),
    };
    eprintln!(
        "compactor {name} of {} at version {}, {} rows: takes {:?}, {} and {} merges at once, {} MiB of memory to count on",
        store.url,
        table.version(),
        table.total_rows(),
        args.take,
        cfg.jobs,
        cfg.old_jobs,
        memory_bytes() >> 20
    );
    let old_jobs = cfg.old_jobs;
    let mut merger = Merger::new(cfg, store.clone(), shape, !args.no_column_stats, metrics.clone(), Some(name.clone()));
    if let Some(places) = places {
        merger.share(places);
    }
    merger.take(scope, (memory_bytes() as f64 * args.memory_share.clamp(0.0, 1.0)) as u64);
    merger.watched(crate::behind::Behind::new(store.url.clone(), crate::behind::By::Compactor(old_jobs), 0, crate::behind::Refusal::NEVER, metrics.clone()));
    let finished = merger.finished();

    // When the table was last asked who keeps it; when another writer last
    // gave it a version; when a merge last ended; whether what a quiet
    // table had waiting has been merged; and the look over the store.
    let mut asked: Option<Instant> = None;
    let (mut news, mut ended, mut settled) = (Instant::now(), Instant::now(), false);
    let mut look_over: Option<JoinHandle<()>> = None;
    let mut looked_over = Instant::now();
    let mut looks = 0u64;
    // Set once the table is another compactor's: what is under way is
    // finished, and nothing more begun.
    let mut leaving = false;
    // Set where the compactor stops by itself (`--until-idle-secs`) with
    // merges owed that being tried again will not mend.
    let mut ended_owing = false;
    let kept = Kept(Part::default(), metrics.clone());
    let (mut unread, mut unkept) = (Unasked::default(), Unasked::default());
    loop {
        looks += 1;
        // Set while the catalog does not have the table: nothing is begun on
        // it then, and the looks over the store fail. And while it names an
        // older version than this compactor has: then no look is begun
        // either, which would go by that version.
        let (mut gone, mut set_back) = (false, false);
        // What other writers have committed since the last look.
        match table.refresh().await {
            Ok(new) => {
                if unread.well() {
                    eprintln!("the newest version of the table{called} is read again");
                }
                if new {
                    (news, settled) = (Instant::now(), false);
                }
            }
            Err(err) => {
                (gone, set_back) = (err.is::<crate::iceberg::NotInCatalog>(), err.is::<SetBack>());
                unread.say(format_args!("the newest version of the table{called} could not be read"), &err);
            }
        }
        // One that waits asks as soon as the version it has just read names
        // nobody, or a name that has run out, and not only at its next turn.
        // And where a catalog says who keeps the table, at every look: the
        // asking makes no version of the table.
        let free = !merger.keeping() && (table.keeper_in_catalog() || table.keeper().map_or(true, |(holder, until)| holder != name && until <= unix_ms() as i64));
        if free || asked.map_or(true, |at| at.elapsed() >= lease / 4) {
            asked = Some(Instant::now());
            match table.keep_as(&name, lease).await {
                Ok(keeps) => {
                    unkept.well();
                    if keeps != merger.keeping() {
                        eprintln!("compactor {name} {} the table{called}", if keeps { "keeps" } else { "does not keep" });
                    }
                    merger.keeps(keeps);
                    kept.set(keeps);
                }
                // Said at the look before it.
                Err(err) if set_back && err.is::<SetBack>() => {}
                Err(err) => unkept.say(format_args!("could not ask who keeps the table{called}"), &err),
            }
        }
        // A merge begun while it kept the table is put in it either way.
        merger.settle(&mut table, None).await;
        if leaving && merger.idle() {
            break;
        }
        if let (true, true, false, Some(cfg)) = (gone, merger.keeping(), leaving, upkeep.as_ref()) {
            look_over_store(&table, cfg, &metrics, &mut look_over, &mut looked_over);
        } else if merger.keeping() && !leaving && !set_back {
            merger.plan(&mut table).await;
            if let Some(quiet) = quiet {
                // And once more after whatever a merge has put in the
                // table since: a fold leaves each day files to put together.
                if merger.changed() {
                    settled = false;
                }
                if !settled && news.elapsed() >= quiet && merger.idle() {
                    if let Some(under_way) = merger.plan_quiet(&mut table).await {
                        settled = !under_way;
                    }
                }
            }
            if let Some(cfg) = upkeep.as_ref() {
                tidy(&mut table, cfg, &merger, &metrics, &mut look_over, &mut looked_over).await;
            }
        }
        if let Some(idle) = args.until_idle_secs {
            let idle = Duration::from_secs_f64(idle);
            if merger.idle() && metrics.old_rows_waiting.load(Relaxed) == 0 && news.elapsed() >= idle && ended.elapsed() >= idle {
                // A merge that failed and has not gone through since is
                // owed, and under way to nobody while it waits: it is made
                // again when its wait is over, and that is waited for
                // here, however long. One that has failed so many times in
                // the same way is not mended by being tried again, and
                // does not keep a compactor for ever: once every merge
                // owed is such, this stops and says what it leaves owed.
                let owed = merger.owed();
                if owed.iter().all(Owed::plain) {
                    ended_owing = !owed.is_empty();
                    break;
                }
            }
        }
        tokio::select! {
            first = finished.recv_async() => {
                if let Ok(first) = first {
                    merger.settle(&mut table, Some(first)).await;
                    ended = Instant::now();
                }
            }
            _ = tokio::time::sleep(look) => {}
            _ = told(&mut hand_over), if !leaving => {
                // The table is another compactor's now. A merge that has
                // its place is finished; one still waiting for a place is
                // given up, for the other to make: a compactor that is
                // behind would else keep the table for as long as it is.
                leaving = true;
                merger.leave();
            }
            _ = tokio::signal::ctrl_c() => break,
            _ = sigterm.recv() => break,
        }
    }
    // The compactor is stopping and begins nothing more. The merges of
    // fresh commits under way are finished. One of old files is ended
    // where it is, and what it was sending given up in the store: a file
    // it had stored whole is cleared with the other files no version
    // names. A merge that fails now is not tried again, and the log says
    // so; what is read below names it as owed.
    merger.stop(&mut table).await;
    // What the table is owed as this goes, read while there is a merger to
    // say it: its figures leave the process's counts with it.
    let (waiting_after, owed): (u64, Vec<serde_json::Value>) = (merger.waiting_after(), merger.owed().iter().map(Owed::said).collect());
    let bound_for_positions = merger.bound_for_positions();
    if ended_owing {
        let mut ways: Vec<&str> = owed.iter().filter_map(|owed| owed["way"].as_str()).collect();
        ways.sort_unstable();
        ways.dedup();
        eprintln!(
            "compactor {name} stops with {} merges of the table{called} owed, which failed {} times or more running in the same way ({}) and will not go through until what they fail for is mended",
            owed.len(),
            crate::merger::ALIKE_PLAIN,
            ways.join("; ")
        );
    }
    if let Some(look) = look_over {
        let _ = look.await;
    }
    // The table is the next compactor's at once: one started in this one's
    // place, as at a rollout, does not wait for this one's name to run out.
    if merger.keeping() {
        match table.let_go(&name).await {
            Ok(true) => eprintln!("compactor {name} gives the table{called} up"),
            Ok(false) => {}
            Err(err) => eprintln!("the table{called} names compactor {name} until its name runs out: {err:#}"),
        }
    }
    Ok(json!({
        "table": store.url,
        "compactor": name,
        "take": format!("{:?}", args.take).to_lowercase(),
        "seconds": (started.elapsed().as_secs_f64() * 1000.0).round() / 1000.0,
        "looks": looks,
        "version": table.version(),
        "rows": table.total_rows(),
        "merges_waiting_after_failure": waiting_after,
        "max_file_bytes_for_positions": bound_for_positions,
        "merges_owed": owed,
        "ended_owing": ended_owing,
    }))
}

/// What the server that keeps a table does for it beside merging, as the
/// committer of a server without a compactor does: old snapshots out of
/// the metadata of a table at rest, and at each interval the commits past
/// the table's retention let go and the store looked over.
async fn tidy(table: &mut Table, cfg: &UpkeepConfig, merger: &Merger, metrics: &Arc<Metrics>, look_over: &mut Option<JoinHandle<()>>, looked_over: &mut Instant) {
    match table.expire(unix_ms() as i64 - cfg.keep.as_millis() as i64).await {
        Ok(Some(outcome)) => {
            metrics.expire_commits.fetch_add(1, Relaxed);
            metrics.commit_conflicts.fetch_add(u64::from(outcome.conflicts), Relaxed);
            metrics.metadata_bytes.fetch_add(outcome.metadata_bytes, Relaxed);
            metrics.file_list_ns.fetch_add(outcome.file_list_ns, Relaxed);
            metrics.file_list_bytes.fetch_add(outcome.file_list_bytes, Relaxed);
        }
        Ok(None) => {}
        Err(err) => {
            table.say_left("old snapshots stay in the metadata for now", &err);
            // What follows would come to the same.
            if err.is::<SetBack>() {
                return;
            }
        }
    }
    if !look_is_due(cfg, look_over, looked_over) {
        return;
    }
    // The table's own word on how long first, then what this compactor is told.
    if let Some(retention) = table.retention().or(cfg.retention) {
        match crate::upkeep::drop_old(table, retention, &merger.reading(), false).await {
            Ok(dropped) if dropped.commits > 0 => {
                metrics.retention_commits.fetch_add(1, Relaxed);
                metrics.retention_files.fetch_add(dropped.files, Relaxed);
                metrics.retention_rows.fetch_add(dropped.rows, Relaxed);
                metrics.retention_bytes.fetch_add(dropped.bytes, Relaxed);
            }
            Ok(_) => {}
            Err(err) => {
                table.say_left("rows past the table's retention stay for now", &err);
                if err.is::<SetBack>() {
                    return;
                }
            }
        }
    }
    // And the commits no merge takes again are listed in fewer manifests.
    for _ in 0..crate::upkeep::GATHER_ROUNDS {
        let gathered = match crate::upkeep::commits_of(table).await {
            Ok(commits) => {
                let settled = merger.settled(&commits);
                crate::upkeep::gather(table, &commits, settled).await
            }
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
                if err.is::<SetBack>() {
                    return;
                }
                break;
            }
        }
    }
    // And the lists of its files an earlier release left without a sum have
    // one from here on.
    if let Err(err) = table.seal().await {
        table.say_left("the table's lists of files stay as they are for now", &err);
        if err.is::<SetBack>() {
            return;
        }
    }
    look_over_store(table, cfg, metrics, look_over, looked_over);
}

/// Whether the next look over the table's store is due, and none is under way.
fn look_is_due(cfg: &UpkeepConfig, look_over: &Option<JoinHandle<()>>, looked_over: &Instant) -> bool {
    looked_over.elapsed() >= cfg.interval && look_over.as_ref().is_none_or(|look| look.is_finished())
}

/// Begin that look, where it is due.
fn look_over_store(table: &Table, cfg: &UpkeepConfig, metrics: &Arc<Metrics>, look_over: &mut Option<JoinHandle<()>>, looked_over: &mut Instant) {
    if !look_is_due(cfg, look_over, looked_over) {
        return;
    }
    *looked_over = Instant::now();
    let (store, cfg, metrics, shape) = (table.store().clone(), cfg.clone(), metrics.clone(), table.options().shape);
    *look_over = Some(tokio::spawn(async move { crate::upkeep::run_counted(&store, shape, &cfg, &metrics).await }));
}

/// What `siglake compact` runs: the work of the table, or of the tables
/// of its namespaces where none is given, and then, whether that failed or
/// not, the waits a program owes before it ends
/// ([`crate::sink::settling`]). A compactor that stops ends its merges of
/// old files where they are ([`Merger::end`]); what they were sending is
/// given up by tasks begun only then, and is waited for here, once.
async fn compact_command(table: Option<Store>, args: &CompactArgs, metrics: Arc<Metrics>) -> Result<serde_json::Value> {
    crate::sink::settling(async {
        match table {
            Some(store) => compact(store, args, metrics).await,
            None => {
                let catalog = Catalog::from_env()?.context("--namespace names tables of a catalog, and SIGLAKE_CATALOG names none")?;
                compact_namespaces(catalog, args, metrics).await
            }
        }
    })
    .await
}

/// Answer `/metrics`, `/stats` and `/healthz`.
async fn answer(listener: tokio::net::TcpListener, metrics: Arc<Metrics>) {
    let server = auto::Builder::new(TokioExecutor::new());
    loop {
        let Ok((stream, _)) = listener.accept().await else { continue };
        let (server, metrics) = (server.clone(), metrics.clone());
        tokio::spawn(async move {
            let service = service_fn(move |req: Request<hyper::body::Incoming>| {
                let metrics = metrics.clone();
                async move {
                    let (status, kind, body) = match (req.method(), req.uri().path()) {
                        (&Method::GET, "/metrics") => (StatusCode::OK, "text/plain; version=0.0.4", prometheus(&metrics.snapshot()).into_bytes()),
                        (&Method::GET, "/stats") => (StatusCode::OK, "application/json", serde_json::to_vec(&metrics.snapshot()).unwrap_or_default()),
                        (&Method::GET, "/healthz") => (StatusCode::OK, "text/plain", b"ok".to_vec()),
                        _ => (StatusCode::NOT_FOUND, "text/plain", b"not found".to_vec()),
                    };
                    let mut resp = Response::new(Full::new(Bytes::from(body)));
                    *resp.status_mut() = status;
                    resp.headers_mut().insert(CONTENT_TYPE, HeaderValue::from_static(kind));
                    Ok::<_, Infallible>(resp)
                }
            });
            let _ = server.serve_connection(TokioIo::new(stream), service).await;
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    /// What compactors said of what they could not ask or read ([`Unasked`]).
    pub(super) static SAID: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());

    /// A compactor bounds the stored bytes a merged file has sources of as
    /// `--max-file-gib` says: 128 GiB unless told, and none at 0.
    #[test]
    fn a_compactor_bounds_a_merged_files_bytes_as_its_flag_says() {
        let policy = |flags: &[&str]| Cli::parse_from(["x", "--table", "file:///nowhere", "--name", "c1"].iter().chain(flags).copied()).args.policy();
        assert_eq!(policy(&[]).max_file_bytes, 128 << 30);
        assert_eq!(policy(&["--max-file-gib", "0.5"]).max_file_bytes, 1 << 29);
        assert_eq!(policy(&["--merge-max-file-gib", "2"]).max_file_bytes, 2 << 30);
        assert_eq!(policy(&["--max-file-gib", "0"]).max_file_bytes, 0);
    }

    #[derive(Parser)]
    struct Cli {
        #[command(flatten)]
        args: CompactArgs,
    }

    /// A merge that failed and waits to be made again is owed: a
    /// compactor told to stop when it has nothing to do does not stop
    /// while such a merge waits, however much longer than its idle time
    /// the wait is. A merge that cannot go through does not keep it for
    /// ever either: once every merge owed has failed five times running in
    /// the same way it stops, its report names what it leaves owed and
    /// how many of them still wait, and its status is not zero.
    #[test]
    fn a_compactor_does_not_stop_as_idle_while_a_merge_is_owed() {
        let dir = std::env::temp_dir().join(format!("siglake-compact-owed-{}", uuid::Uuid::now_v7().simple()));
        let location = format!("file://{}", dir.display());
        let spec: SinkSpec = location.parse().unwrap();
        let store = Store::open(&spec, "us-west-2").unwrap().unwrap();
        let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
        // Four commits of one small file each, and none of the files is
        // there: their merge is due, and fails the same way each time.
        runtime.block_on(async {
            let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
            for commit in 0..4i64 {
                let file = crate::iceberg::DataFile {
                    path: store.url_for(&format!("data/gone-{commit}.parquet")),
                    size: 4096,
                    rows: 1000,
                    min_ts_ns: commit * 1_000_000_000,
                    max_ts_ns: commit * 1_000_000_000 + 999,
                    sorted: true,
                    day: None,
                    stats: None,
                    index: None,
                    index_blob: None,
                };
                table.append(&[file], None).await.unwrap();
            }
        });
        // Idle for 50 ms is over long before the merge's third wait is.
        let args = Cli::parse_from(["x", "--table", &location, "--name", "c1", "--take", "all", "--merge-factor", "2", "--max-merge-factor", "4", "--look-secs", "0.02", "--until-idle-secs", "0.05", "--upkeep=false"]).args;
        let began = Instant::now();
        let report = runtime.block_on(async { tokio::time::timeout(Duration::from_secs(300), compact(store.clone(), &args, Arc::new(Metrics::default()))).await }).expect("the compactor did not stop").unwrap();
        let took = began.elapsed();
        let owed = report["merges_owed"].as_array().unwrap();
        assert_eq!((owed.len(), report["ended_owing"].as_bool(), report["merges"].as_u64()), (1, Some(true), Some(0)), "{report}");
        // The one merge owed still waited as the compactor stopped, and
        // the report says so. That is asked wherever it is sure, however
        // long this machine took: the merge waited 20 ms here after it
        // first failed and twice as long after each time more, so the
        // wait after its last failure cannot have been over before 20 ms
        // times one less than two to the power of its failures had
        // passed since the compactor began.
        let failures = report["merge_failures"].as_u64().unwrap().min(20);
        let waiting = report["merges_waiting_after_failure"].as_u64();
        assert!(waiting == Some(1) || (waiting == Some(0) && took >= Duration::from_millis(20 * ((1 << failures) - 1))), "{report} in {took:?}");
        assert!(report["merge_failures"].as_u64().unwrap() >= u64::from(crate::merger::ALIKE_PLAIN), "{report}");
        assert!(owed[0]["alike"].as_u64().unwrap() >= u64::from(crate::merger::ALIKE_PLAIN) && owed[0]["failures"].as_u64() == report["merge_failures"].as_u64(), "{report}");
        assert_eq!((owed[0]["what"].as_str(), owed[0]["commits"].as_u64()), (Some("a merge"), Some(4)), "{report}");
        assert!(owed[0]["first_file"].as_str().unwrap().contains("data/gone-") && owed[0]["way"].as_str() == Some("the store refuses the request: no such object"), "{report}");
        // The command itself: its status is not zero. It ends as one that waits for every name of the process that is put off.
        let one = crate::sink::one_at_a_time().blocking_lock();
        let stopped = run_compact(args).unwrap_err();
        drop(one);
        assert!(format!("{stopped:#}").contains("1 merges owed"), "{stopped:#}");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A compactor whose table goes from the catalog makes none, begins
    /// nothing on it and deletes nothing, and its looks over the store fail;
    /// so does one that begins on a table that another program has made anew
    /// over the old one's files, as releases before this one did, and one that
    /// had the old one makes none, since the catalog names an older version.
    /// With the table back it goes on. One that is started while the table is
    /// gone waits for it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_compactor_deletes_nothing_of_a_table_that_its_catalog_has_lost() {
        use crate::iceberg::tests::{all_under, made_anew_by_an_older_release, named_before, of_three_commits};
        let (dir, store, catalog, name, table) = of_three_commits().await;
        let older = named_before(&table, 2);
        drop(table);
        let at = catalog.current(&name).await.unwrap().unwrap();
        let location = format!("file://{}", dir.display());
        // It keeps what a version replaced for an hour, and nothing that no version names.
        let args = ["x", "--table", &location, "--name", "c1", "--look-secs", "0.02", "--merge-factor", "100", "--max-merge-factor", "100", "--quiet-secs", "0", "--upkeep-keep-secs", "3600", "--upkeep-interval-secs", "0.02", "--upkeep-orphan-secs", "0.001"].map(str::to_string);
        let begin = |store: Store| {
            let (args, metrics) = (Cli::parse_from(&args).args, Arc::new(Metrics::default()));
            let counts = metrics.clone();
            (tokio::spawn(async move { compact(store, &args, metrics).await }), counts)
        };
        let looks = |of: &Arc<Metrics>| (of.upkeep_runs.load(Relaxed), of.upkeep_failures.load(Relaxed));
        let until = async |what: &str, holds: &dyn Fn() -> bool| {
            let from = Instant::now();
            while !holds() {
                assert!(from.elapsed() < Duration::from_secs(60), "{what}");
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        let (work, counts) = begin(store.clone());
        until("looks are made", &|| looks(&counts).0 >= 2).await;
        assert_eq!(looks(&counts).1, 0);
        assert!(catalog.forget(&name).await.unwrap());
        let before = all_under(&dir);
        // The look that was under way may have begun before.
        until("looks fail", &|| looks(&counts).1 >= 1).await;
        let (good, failed) = looks(&counts);
        until("looks fail", &|| looks(&counts).1 >= failed + 3).await;
        assert_eq!(looks(&counts).0, good, "a look over a table that is gone was counted as a good one");
        assert!(all_under(&dir) == before && catalog.current(&name).await.unwrap().is_none());
        let said = || SAID.lock().unwrap().iter().filter(|said| said.contains(&store.url)).cloned().collect::<Vec<_>>();
        assert_eq!(said(), [format!("the newest version of the table could not be read, and that is tried again at each look: the catalog at {} no longer has the table {name}, which this program had at version 4: nothing is committed to it. Its files are still at {}, and siglake catalog point puts it back", catalog.place(), store.url)]);
        // One started meanwhile.
        let (late, late_counts) = begin(store.clone());
        until("it is said", &|| said().len() == 2).await;
        assert!(said()[1].starts_with(&format!("the table has no compactor, and that is tried again at each look: the catalog at {} has no table {name}, and the files of one lie at {}: ", catalog.place(), store.url)), "{:?}", said());
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!late.is_finished() && looks(&late_counts) == (0, 0) && said().len() == 2);

        made_anew_by_an_older_release(&dir, &store).await;
        until("looks fail", &|| looks(&late_counts).1 >= 3).await;
        let had = looks(&counts);
        until("looks fail", &|| looks(&late_counts).1 >= 6).await;
        assert_eq!((looks(&counts), looks(&late_counts).0), (had, 0));
        let now = all_under(&dir);
        assert!(before.keys().filter(|file| !file.ends_with("metadata/v1.files.json.zst")).all(|file| now.contains_key(file)), "a file of the table that the catalog lost was deleted");
        crate::catalog::point(&catalog, &name, &at, "us-west-2").await.unwrap();
        let (good, _) = looks(&counts);
        until("looks are good again", &|| looks(&counts).0 >= good + 3).await;
        assert_eq!(crate::iceberg::read_snapshot(&store, Shape::Otel).await.unwrap().unwrap().rows, 150);
        late.abort();

        // While the catalog names an older version the one at work makes no
        // look, and one that is started waits and says why.
        assert!(catalog.swap(&name, Some(&at), &older).await.unwrap());
        tokio::time::sleep(Duration::from_millis(300)).await;
        let (before, had) = (all_under(&dir), looks(&counts));
        let (late, late_counts) = begin(store.clone());
        // The one at work says it too, before it or after.
        let line = format!("the table could not be opened, and that is tried again at each look: the catalog at {} names version 2 of the table {name}, and version 4 was made, with 150 rows: ", catalog.place());
        until("it is said", &|| said().iter().any(|said| said.starts_with(&line))).await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(!late.is_finished() && all_under(&dir) == before);
        assert_eq!((looks(&counts), looks(&late_counts)), (had, (0, 0)));
        assert!(catalog.swap(&name, Some(&older), &at).await.unwrap());
        until("looks are good again", &|| looks(&counts).0 >= had.0 + 3).await;
        work.abort();
        late.abort();
        assert!(catalog.forget(&name).await.unwrap());
        std::fs::remove_dir_all(&dir).ok();
    }

    /// Where `SIGLAKE_TEST_CATALOG` names a database: a compactor that
    /// starts while another session has the catalog's tables locked, for
    /// longer than a statement waits there, waits for them and then works.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_compactor_that_starts_while_the_catalog_is_locked_waits_for_it() {
        use crate::catalog::tests::{drop_database, own_database};
        let Some(url) = std::env::var("SIGLAKE_TEST_CATALOG").ok().filter(|url| !url.trim().is_empty()) else { return };
        let (url, own) = (url.trim(), own_database(url.trim()).await);
        let dir = std::env::temp_dir().join(format!("siglake-compact-locked-{}", uuid::Uuid::now_v7().simple()));
        let location = format!("file://{}", dir.display());
        let store = Store::open(&location.parse().unwrap(), "us-west-2").unwrap().unwrap();
        let store = store.in_catalog(Catalog::postgres(&own), crate::catalog::TableName { namespace: "locked".to_string(), table: "logs".to_string() });
        Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        // A catalog with no connection yet, as a program that has just been
        // started has: it meets the lock in what it asks as it connects.
        let store = store.in_catalog(Catalog::postgres(&own), crate::catalog::TableName { namespace: "locked".to_string(), table: "logs".to_string() });
        let holder = crate::iceberg::tests::session(&own).await;
        holder.batch_execute("BEGIN; LOCK TABLE iceberg_tables IN ACCESS EXCLUSIVE MODE").await.unwrap();
        let args = Cli::parse_from(["x", "--table", &location, "--name", "c1", "--look-secs", "0.02", "--until-idle-secs", "0.05", "--upkeep=false"]).args;
        let work = tokio::spawn(async move { compact(store, &args, Arc::new(Metrics::default())).await });
        tokio::time::sleep(crate::catalog::LOCK_WAIT * 5 / 2).await;
        assert!(!work.is_finished(), "{:?}", work.await);
        holder.batch_execute("ROLLBACK").await.unwrap();
        let report = tokio::time::timeout(Duration::from_secs(30), work).await.expect("the compactor did not stop").unwrap().unwrap();
        assert_eq!(report["compactor"].as_str(), Some("c1"), "{report}");
        drop_database(url, &own).await;
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A compactor one of whose merges is refused for what one word's
    /// positions would come to owes nothing for it: it holds the table's
    /// merges to fewer bytes, makes the merge in parts and stops when idle.
    /// Its report counts the refusal and says what the table was held to.
    /// No file here is of a gibibyte, and the least a table is held to is
    /// a byte for the merger this compactor makes: what its report says
    /// the table was held to is under a gibibyte, so it took that.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_compactor_holds_a_table_to_fewer_bytes_for_one_words_positions() {
        // Six files of four thousand rows whose indexes say nine gigabytes
        // of one word between them.
        const CLAIMED: u32 = 1_500_000_000;
        let _least = crate::merger::LeastHere::of(1);
        let (dir, store, _, sizes) = crate::merge::tests::table_claiming(6, CLAIMED).await;
        let location = format!("file://{}", dir.display());
        let refused = crate::merge::PastPositions { word: "n".to_string(), positions: 6 * u64::from(CLAIMED) + 6 * u64::from(crate::index::SEG3_LARGE_BYTES), sources: 6, bytes: sizes.iter().sum() };
        assert!(refused.bound().is_some_and(|bound| bound < crate::merger::POSITIONS_BOUND_LEAST));
        let flags = ["x", "--table", &location, "--name", "c1", "--target-rows", "4000", "--merge-factor", "2", "--min-level-rows", "100", "--old-target-rows", "24000", "--old-after-secs=-1", "--look-secs", "0.02", "--until-idle-secs", "0.3", "--upkeep=false"];
        let report = tokio::time::timeout(Duration::from_secs(300), compact(store.clone(), &Cli::parse_from(flags).args, Arc::new(Metrics::default()))).await.expect("the compactor did not stop").unwrap();
        assert_eq!((report["merges_refused_for_positions"].as_u64(), report["max_file_bytes_for_positions"].as_u64()), (Some(1), refused.bound()), "{report}");
        assert_eq!((report["old_merges"].as_u64(), report["merges_bound_by_bytes"].as_u64(), report["rows"].as_u64()), (Some(2), Some(2), Some(24_000)), "{report}");
        assert_eq!((report["merge_failures"].as_u64(), report["merges_waiting_after_failure"].as_u64(), report["merges_owed"].as_array().map(Vec::len), report["ended_owing"].as_bool()), (Some(0), Some(0), Some(0), Some(false)), "{report}");
        // One that met no such merge says no bound.
        let args = Cli::parse_from(["x", "--table", &location, "--name", "c2", "--old-target-rows", "24000", "--look-secs", "0.02", "--until-idle-secs", "0.3", "--upkeep=false"]).args;
        let report = tokio::time::timeout(Duration::from_secs(300), compact(store.clone(), &args, Arc::new(Metrics::default()))).await.expect("the compactor did not stop").unwrap();
        assert_eq!((report["merges_refused_for_positions"].as_u64(), report["max_file_bytes_for_positions"].is_null(), report["old_merges"].as_u64()), (Some(0), true, Some(0)), "{report}");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// The least a table is held to for one word's positions, as a
    /// compactor is released with it. These files are far under a
    /// gibibyte: the refusal holds the table to that and no further, and
    /// the same merge, planned again within it and refused before its work
    /// each time, has failed as any other that fails. A compactor told to
    /// stop when idle stops owing it, and its report says the refusal,
    /// what the table was held to and the merge that is owed.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_compactor_owes_a_merge_refused_within_the_least_a_table_is_held_to() {
        const CLAIMED: u32 = 1_500_000_000;
        let (dir, store, _, _) = crate::merge::tests::table_claiming(6, CLAIMED).await;
        let location = format!("file://{}", dir.display());
        let flags = ["x", "--table", &location, "--name", "c1", "--target-rows", "4000", "--merge-factor", "2", "--min-level-rows", "100", "--old-target-rows", "24000", "--old-after-secs=-1", "--look-secs", "0.02", "--until-idle-secs", "0.05", "--upkeep=false"];
        let report = tokio::time::timeout(Duration::from_secs(300), compact(store.clone(), &Cli::parse_from(flags).args, Arc::new(Metrics::default()))).await.expect("the compactor did not stop").unwrap();
        assert_eq!((report["merges_refused_for_positions"].as_u64(), report["max_file_bytes_for_positions"].as_u64()), (Some(1), Some(crate::merger::POSITIONS_BOUND_LEAST)), "{report}");
        let owed = report["merges_owed"].as_array().unwrap();
        assert_eq!((owed.len(), report["ended_owing"].as_bool(), report["old_merges"].as_u64(), report["merges"].as_u64()), (1, Some(true), Some(0), Some(0)), "{report}");
        assert!(report["merge_failures"].as_u64().unwrap() >= u64::from(crate::merger::ALIKE_PLAIN), "{report}");
        assert!(owed[0]["alike"].as_u64().unwrap() >= u64::from(crate::merger::ALIKE_PLAIN) && owed[0]["failures"].as_u64() == report["merge_failures"].as_u64(), "{report}");
        assert_eq!((owed[0]["what"].as_str(), owed[0]["commits"].as_u64()), (Some("a merge of old files"), Some(6)), "{report}");
        assert!(owed[0]["way"].as_str().is_some_and(|way| way.starts_with("the positions of one term take more than four gigabytes: \"n\" would have ")), "{report}");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A compactor that ends waits for the uploads of its process that
    /// nothing waits for any more, as each command does before its process
    /// ends: its own merges of old files are ended where they are as it
    /// stops, and what they were sending is given up by tasks begun only
    /// then. Here it is an upload let go of before the compactor begins,
    /// into a store that answers nothing to its giving up, so that nothing
    /// ends it while the wait lasts. By a clock that stands still while
    /// anything is at work the compactor's own work takes no time, which
    /// is asked first, with the upload let go of already; and the command,
    /// which is that work and the wait, takes the wait's 20 s.
    ///
    /// How long it took is asked, and not whether the upload had been
    /// given up when it was over. A command waits first for the names
    /// that commits write again, of its whole process, 2 s at the most
    /// under test: where a test beside this one has such a write put off,
    /// that wait runs on by this clock and brings a giving up about by
    /// itself, with no wait for uploads at all.
    #[tokio::test(start_paused = true)]
    async fn a_compactor_that_ends_waits_for_the_uploads_nothing_waits_for() {
        let store = Store { store: Arc::new(object_store::memory::InMemory::new()), prefix: String::new(), url: "memory:///compact-ends".to_string(), pointer: None, again: None };
        Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        let (silent, sent) = crate::sink::tests::Sent::over(u64::MAX);
        sent.silent.store(true, Relaxed);
        sent.slow_ms.store(3_600_000, Relaxed);
        let mut upload = crate::sink::Upload::begin(&silent, &silent.key("data/let-go.parquet"), 1024).await.unwrap();
        upload.put(Bytes::from(vec![7u8; 1024]));
        drop(upload);
        // The store is given, and the table's name is for the report.
        let args = Cli::parse_from(["x", "--table", "file:///nowhere/compact-ends", "--name", "c1", "--look-secs", "0.02", "--until-idle-secs", "0", "--upkeep=false"]).args;
        // The compactor's work by itself.
        let began = tokio::time::Instant::now();
        compact(store.clone(), &args, Arc::new(Metrics::default())).await.unwrap();
        assert!(began.elapsed() < std::time::Duration::from_secs(1), "the compactor's own work took {:?} by a clock that stands still", began.elapsed());
        // The command is that work again, and then the waits: the one for
        // uploads its whole 20 s, and the one before it 2 s at the most.
        let began = tokio::time::Instant::now();
        compact_command(Some(store), &args, Arc::new(Metrics::default())).await.unwrap();
        let took = began.elapsed();
        assert!(took >= std::time::Duration::from_secs(20) && took < std::time::Duration::from_secs(23), "the compactor was over {took:?} on, with an upload of its process still being given up");
        assert_eq!(sent.counted(), (1, 0, 0));
    }

    /// A compactor started on a table nobody writes to, with nothing due,
    /// asks to keep it, finds nothing, stops when told it may and gives
    /// the table up as it goes. One started while another's name stands
    /// waits.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_compactor_keeps_a_table_and_stops_when_idle() {
        let dir = std::env::temp_dir().join(format!("siglake-compact-{}", uuid::Uuid::now_v7().simple()));
        let location = format!("file://{}", dir.display());
        let spec: SinkSpec = location.parse().unwrap();
        let store = Store::open(&spec, "us-west-2").unwrap().unwrap();
        let mut table = Table::open_or_create(store.clone(), TableOptions::default()).await.unwrap();
        let args = Cli::parse_from(["x", "--table", &location, "--name", "c1", "--look-secs", "0.05", "--until-idle-secs", "0.3", "--upkeep=false"]).args;
        assert_eq!(args.compactor_name(), "c1");
        let metrics = Arc::new(Metrics::default());
        let report = compact(store.clone(), &args, metrics.clone()).await.unwrap();
        assert_eq!((report["compactor"].as_str(), report["merges"].as_u64(), report["merge_failures"].as_u64()), (Some("c1"), Some(0), Some(0)));
        assert!(report["looks"].as_u64().unwrap() >= 2, "{report}");
        // The table named it, in one version, and names nobody now that
        // it has gone, in the next: whoever asks has the table at once.
        table.refresh().await.unwrap();
        assert_eq!((table.version(), table.keeper()), (3, None));
        // One that was stopped without the chance leaves its name standing,
        // and a second compactor waits while it does.
        assert!(table.keep_as("c1", Duration::from_secs(60)).await.unwrap());
        let args = Cli::parse_from(["x", "--table", &location, "--name", "c2", "--look-secs", "0.05", "--until-idle-secs", "0.3", "--upkeep=false"]).args;
        compact(store.clone(), &args, Arc::new(Metrics::default())).await.unwrap();
        table.refresh().await.unwrap();
        assert_eq!((table.version(), table.keeper().map(|(holder, _)| holder)), (4, Some("c1".to_string())));
        // When the name is taken away, one that waits has the table within
        // a look or two, long before its next turn to ask (a quarter of
        // --lease-secs, thirty seconds here).
        let waiting = {
            let (store, location) = (store.clone(), location.clone());
            tokio::spawn(async move {
                let args = Cli::parse_from(["x", "--table", &location, "--name", "c3", "--look-secs", "0.05", "--until-idle-secs", "1.5", "--upkeep=false"]).args;
                compact(store, &args, Arc::new(Metrics::default())).await.unwrap()
            })
        };
        tokio::time::sleep(Duration::from_millis(300)).await;
        table.refresh().await.unwrap();
        assert_eq!(table.keeper().map(|(holder, _)| holder), Some("c1".to_string()));
        assert!(table.let_go("c1").await.unwrap());
        let gave_up = Instant::now();
        loop {
            tokio::time::sleep(Duration::from_millis(20)).await;
            table.refresh().await.unwrap();
            if table.keeper().map(|(holder, _)| holder) == Some("c3".to_string()) {
                break;
            }
            assert!(gave_up.elapsed() < Duration::from_secs(1), "the waiting compactor did not take the table");
        }
        waiting.await.unwrap();
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A compactor whose merge has lost a commit to another writer ends it at
    /// its next look, though it is not told that a merge has ended and though
    /// it no longer keeps the table by then, as one does not whose name ran
    /// out while it was held up. It says so in its report, as no failure.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_compactor_ends_a_merge_whose_commit_another_writer_took() {
        const NAME: &str = "a-compactor-ends-a-merge";
        let store = Store { store: Arc::new(object_store::memory::InMemory::new()), prefix: NAME.to_string(), url: format!("memory:///{NAME}"), pointer: None, again: None };
        let (store, watched) = crate::stops::Watched::over(&store);
        let store = store.in_catalog(Catalog::memory(), TableName { namespace: "tests".to_string(), table: "ends".to_string() });
        let (mut table, _) = crate::merge::tests::old_files(&store, 1).await;
        // A day later, so that those before are old.
        let newer = crate::iceberg::DataFile { path: store.url_for("data/ef-0.parquet"), size: 4096, rows: 10, min_ts_ns: 1_800_000_000_000_000_000, max_ts_ns: 1_800_000_000_000_000_999, sorted: true, day: None, stats: None, index: None, index_blob: None };
        table.append(&[newer], None).await.unwrap();
        watched.answers.send_replace(false);
        let args = Cli::parse_from(["x", "--table", "null", "--name", "c1", "--target-rows", "1000", "--old-target-rows", "4000", "--look-secs", "0.05", "--lease-secs", "0.4", "--until-idle-secs", "0.3", "--upkeep=false"]).args;
        let metrics = Arc::new(Metrics::default());
        let compactor = tokio::spawn({
            let (store, metrics) = (store.clone(), metrics.clone());
            async move { compact(store, &args, metrics).await.unwrap() }
        });
        let began = Instant::now();
        while watched.reading() == 0 {
            assert!(began.elapsed() < Duration::from_secs(60) && !compactor.is_finished(), "the compactor begins no merge");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        // The table is another's to keep from here on, and it knows. Then the
        // other merges some of the same commits.
        table.let_go("c1").await.unwrap();
        while !table.keep_as("c2", Duration::from_secs(600)).await.unwrap() {
            assert!(began.elapsed() < Duration::from_secs(60), "the table is kept for good");
            table.let_go("c1").await.unwrap();
        }
        while metrics.compactor_tables_kept.load(Relaxed) > 0 {
            assert!(began.elapsed() < Duration::from_secs(60), "the compactor takes the table for its own yet");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        crate::merge::tests::written_again_by_another(&store, &["ab-00-000003.parquet"]).await;
        let took = Instant::now();
        while metrics.merges_overtaken.load(Relaxed) == 0 {
            assert!(took.elapsed() < Duration::from_secs(10), "the merge goes on");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!((watched.reading(), watched.read()), (0, 0));
        let report = tokio::time::timeout(Duration::from_secs(60), compactor).await.expect("the compactor does not stop").unwrap();
        assert_eq!((report["merges_overtaken"].as_u64(), report["merge_failures"].as_u64(), report["old_merges"].as_u64()), (Some(1), Some(0), Some(0)), "{report}");
    }

    /// A compactor of a namespace keeps every table the catalog has under
    /// it, one made after it began among them and none of another
    /// namespace, and gives each up as it stops.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_compactor_of_a_namespace_finds_its_tables_as_they_are_made() {
        let dir = std::env::temp_dir().join(format!("siglake-compact-ns-{}", uuid::Uuid::now_v7().simple()));
        let catalog = Catalog::memory();
        let make = |name: &'static str, shape: Shape| {
            let (catalog, dir) = (catalog.clone(), dir.clone());
            async move {
                let spec: SinkSpec = format!("file://{}", dir.join(name.replace('.', "/")).display()).parse().unwrap();
                let store = Store::open(&spec, "us-west-2").unwrap().unwrap().in_catalog(catalog, TableName::parse(name).unwrap());
                Table::open_or_create(store, TableOptions { shape, ..TableOptions::default() }).await.unwrap()
            }
        };
        let mut logs = make("acme.logs", Shape::Otel).await;
        make("acme.spans", Shape::Traces).await;
        make("other.logs", Shape::Otel).await;
        let args = Cli::parse_from(["x", "--namespace", "acme", "--name", "c1", "--look-secs", "0.05", "--find-secs", "0.05", "--until-idle-secs", "0.6", "--upkeep=false"]).args;
        assert!(args.table.is_none());
        let metrics = Arc::new(Metrics::default());
        let later = async {
            tokio::time::sleep(Duration::from_millis(200)).await;
            make("acme.later", Shape::Metrics).await;
        };
        let (report, _) = tokio::join!(compact_namespaces(catalog.clone(), &args, metrics.clone()), later);
        let report = report.unwrap();
        let names: Vec<&str> = report["of_tables"].as_array().unwrap().iter().map(|table| table["name"].as_str().unwrap()).collect();
        assert_eq!(names, ["acme.later", "acme.logs", "acme.spans"], "{report}");
        assert_eq!((report["tables"].as_u64(), report["table_failures"].as_u64(), report["merge_failures"].as_u64()), (Some(3), Some(0), Some(0)), "{report}");
        // Each was kept in its turn and is nobody's now.
        assert!(logs.keep_as("c2", Duration::from_secs(60)).await.unwrap());
        assert!(logs.let_go("c2").await.unwrap());
        assert_eq!(metrics.old_rows_waiting.load(Relaxed), 0);

        // Told every namespace, it has the other's table as well.
        assert_eq!(catalog.namespaces().await.unwrap(), ["acme", "other"]);
        let args = Cli::parse_from(["x", "--all-namespaces", "--name", "c1", "--look-secs", "0.05", "--find-secs", "0.05", "--until-idle-secs", "0.3", "--upkeep=false"]).args;
        let report = compact_namespaces(catalog.clone(), &args, Arc::new(Metrics::default())).await.unwrap();
        let names: Vec<&str> = report["of_tables"].as_array().unwrap().iter().map(|table| table["name"].as_str().unwrap()).collect();
        assert_eq!(names, ["acme.later", "acme.logs", "acme.spans", "other.logs"], "{report}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_table_is_one_compactors_and_changes_hands_only_with_its_own() {
        let tables: Vec<TableName> = (0..200).map(|n| TableName { namespace: format!("ns{}", n % 7), table: format!("t{n}") }).collect();
        let names = |all: &[&str]| -> Vec<String> { all.iter().map(|name| name.to_string()).collect() };
        let (two, three) = (names(&["c1", "c2"]), names(&["c1", "c2", "c3"]));
        assert_eq!(owner(&tables[0], &[]), None);
        assert!(tables.iter().all(|table| owner(table, &names(&["c1"])) == Some("c1")));
        // Whatever order the names are known in, the answer is the same.
        assert!(tables.iter().all(|table| owner(table, &two) == owner(table, &names(&["c2", "c1"]))));
        // Each of two has near half, and each of three near a third.
        let share = |all: &[String], who: &str| tables.iter().filter(|table| owner(table, all) == Some(who)).count();
        assert!((70..=130).contains(&share(&two, "c1")), "{}", share(&two, "c1"));
        for who in ["c1", "c2", "c3"] {
            assert!((40..=95).contains(&share(&three, who)), "{who}: {}", share(&three, who));
        }
        // A third compactor takes tables from the two and moves none between them.
        assert!(tables.iter().all(|table| owner(table, &three) == Some("c3") || owner(table, &three) == owner(table, &two)));
    }

    /// Two compactors of one namespace have its tables between them, each
    /// table one's; when a compactor comes, the one at work hands it its
    /// tables; when it is gone, the one left has them all.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn compactors_share_the_tables_of_a_namespace() {
        let dir = std::env::temp_dir().join(format!("siglake-compact-share-{}", uuid::Uuid::now_v7().simple()));
        let catalog = Catalog::memory();
        let mut all = Vec::new();
        for n in 0..8 {
            let name = TableName { namespace: "acme".to_string(), table: format!("t{n}") };
            let spec: SinkSpec = format!("file://{}", dir.join(&name.table).display()).parse().unwrap();
            let store = Store::open(&spec, "us-west-2").unwrap().unwrap().in_catalog(catalog.clone(), name.clone());
            Table::open_or_create(store, TableOptions::default()).await.unwrap();
            all.push(name);
        }
        let both = vec!["c1".to_string(), "c2".to_string()];
        let of = |who: &str| -> Vec<String> { all.iter().filter(|table| owner(table, &both) == Some(who)).map(|table| table.to_string()).collect() };
        assert!(!of("c1").is_empty() && !of("c2").is_empty(), "eight tables fall to one of two compactors: other names are needed for this test");
        let args = |name: &str, idle: &str| Cli::parse_from(["x", "--namespace", "acme", "--name", name, "--look-secs", "0.05", "--find-secs", "0.05", "--until-idle-secs", idle, "--upkeep=false"]).args;
        let worked = |report: &serde_json::Value, handed: bool| -> Vec<String> {
            let tables = report["of_tables"].as_array().unwrap().iter().filter(|table| table.get("handed_to").is_some() == handed);
            tables.map(|table| table["name"].as_str().unwrap().to_string()).collect()
        };

        // Both at work from the start: the first has its own tables and no
        // other. It leaves, having nothing to do, and the second, which
        // stays, then has the first's tables beside its own.
        let acme = ["acme".to_string()];
        catalog.compactors("c1", &acme, 60_000).await.unwrap();
        catalog.compactors("c2", &acme, 60_000).await.unwrap();
        // One of another namespace is at work too, and has no part in these.
        catalog.compactors("c0", &["other".to_string()], 60_000).await.unwrap();
        let (a1, a2) = (args("c1", "0.3"), args("c2", "1.5"));
        let (one, two) = tokio::join!(compact_namespaces(catalog.clone(), &a1, Arc::new(Metrics::default())), compact_namespaces(catalog.clone(), &a2, Arc::new(Metrics::default())));
        let (one, two) = (one.unwrap(), two.unwrap());
        assert_eq!(worked(&one, false), of("c1"), "{one}");
        assert_eq!(worked(&two, false).len(), 8, "{two}");
        assert_eq!((worked(&one, true).len(), worked(&two, true).len()), (0, 0));
        // Each took its name off the list as it left.
        catalog.compactor_gone("c0").await.unwrap();
        assert_eq!(catalog.compactors("c9", &acme, 1).await.unwrap(), [("c9".to_string(), "acme".to_string())]);
        tokio::time::sleep(Duration::from_millis(5)).await;

        // One at work on all of them when a second says it is at work: the
        // first hands the second its tables and keeps its own.
        let a1 = args("c1", "1.2");
        let comes = async {
            tokio::time::sleep(Duration::from_millis(300)).await;
            // The second is one of every namespace: this one among them.
            catalog.compactors("c2", &[], 60_000).await.unwrap();
        };
        let (one, _) = tokio::join!(compact_namespaces(catalog.clone(), &a1, Arc::new(Metrics::default())), comes);
        let one = one.unwrap();
        assert_eq!((worked(&one, false), worked(&one, true)), (of("c1"), of("c2")), "{one}");
        assert_eq!(one["tables_handed_over"].as_u64(), Some(of("c2").len() as u64));

        // The second gone, the first has them all.
        catalog.compactor_gone("c2").await.unwrap();
        let one = compact_namespaces(catalog.clone(), &args("c1", "0.3"), Arc::new(Metrics::default())).await.unwrap();
        assert_eq!(worked(&one, false).len(), 8, "{one}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// When `expire` finds nothing to expire and `drop_old` or `seal` sees
    /// `SetBack`, `tidy` returns without spawning upkeep over the store.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn tidy_starts_no_upkeep_after_a_set_back() {
        use crate::iceberg::tests::{named_before, of_three_commits, there};
        let merger_for = |store: &Store, metrics: &Arc<Metrics>| {
            let cfg = MergeConfig { policy: Default::default(), jobs: 1, old_jobs: 1, fetches: 1, keep_bytes: 1 << 20, left_after: None, quiet: None, runtime: tokio::runtime::Handle::current(), fold: None };
            Merger::new(cfg, store.clone(), Shape::Otel, false, metrics.clone(), Some("c1".to_string()))
        };

        // Case 1: `seal` discovers `SetBack` on a freshly opened handle (`sealed == None`).
        let (dir, store, catalog, name, table) = of_three_commits().await;
        let (at, before) = (catalog.current(&name).await.unwrap().unwrap(), named_before(&table, 2));
        drop(table);
        let mut table = Table::open(store.clone(), TableOptions::default()).await.unwrap().unwrap();
        assert!(catalog.swap(&name, Some(&at), &before).await.unwrap());
        let metrics = Arc::new(Metrics::default());
        let merger = merger_for(&store, &metrics);
        let cfg = UpkeepConfig { keep: Duration::from_secs(3600), interval: Duration::ZERO, orphans_after: Some(Duration::from_secs(1)), retention: None, anothers: false };
        let (mut look_over, mut looked_over) = (None, Instant::now() - Duration::from_secs(60));
        tidy(&mut table, &cfg, &merger, &metrics, &mut look_over, &mut looked_over).await;
        assert!(look_over.is_none(), "tidy spawned upkeep after seal hit SetBack");
        assert!(catalog.forget(&name).await.unwrap());
        let _ = std::fs::remove_dir_all(&dir);

        // Case 2: `drop_old` discovers `SetBack`.
        let (dir, store, catalog, name, mut table) = of_three_commits().await;
        let mut old_file = there(&store, "old", 1).await;
        old_file.min_ts_ns = 1_000;
        old_file.max_ts_ns = 1_000_000_000;
        table.append(&[old_file], None).await.unwrap();
        // Seal v5 first so `seal()` is a no-op and only `drop_old` can catch the set-back.
        table.seal().await.unwrap();
        let before = named_before(&table, 4);
        let at = catalog.current(&name).await.unwrap().unwrap();
        assert!(catalog.swap(&name, Some(&at), &before).await.unwrap());
        let metrics = Arc::new(Metrics::default());
        let merger = merger_for(&store, &metrics);
        let cfg = UpkeepConfig { keep: Duration::from_secs(3600), interval: Duration::ZERO, orphans_after: Some(Duration::from_secs(1)), retention: Some(Duration::from_secs(1)), anothers: false };
        let (mut look_over, mut looked_over) = (None, Instant::now() - Duration::from_secs(60));
        tidy(&mut table, &cfg, &merger, &metrics, &mut look_over, &mut looked_over).await;
        assert!(look_over.is_none(), "tidy spawned upkeep after drop_old hit SetBack");
        assert!(catalog.forget(&name).await.unwrap());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
