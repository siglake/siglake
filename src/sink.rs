//! Where finished Parquet files go: nowhere, a local directory, or S3.
//!
//! Workers hand encoded files to the [`Uploader`] and move on. Uploads run on
//! a small shared I/O runtime; a semaphore bounds how many are in flight, and
//! a worker that finds it full blocks. That is the one place object-store
//! throughput pushes back on the CPU pipeline.

use std::collections::HashMap;
use std::net::IpAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use bytes::Bytes;
use object_store::aws::AmazonS3Builder;
use object_store::client::{DnsFuture, DnsResolver, SpawnedReqwestConnector};
use object_store::local::LocalFileSystem;
use object_store::path::Path as StorePath;
use object_store::{ClientOptions, ObjectStore, ObjectStoreExt, PutPayload, RetryConfig, WriteMultipart};
use parquet::file::metadata::ParquetMetaData;
use tokio::runtime::Handle;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::index::FileSummary;
use crate::metrics::Metrics;
use crate::pipeline::BatchTokens;

/// Parsed `--sink` value.
#[derive(Debug, Clone)]
pub enum SinkSpec {
    /// Encode and discard. Measures the CPU pipeline alone.
    Null,
    /// A local directory.
    Local(PathBuf),
    /// `s3://bucket/prefix`.
    S3 { bucket: String, prefix: String },
}

impl SinkSpec {
    /// The location `relative` under this one.
    pub fn child(&self, relative: &str) -> SinkSpec {
        match self {
            SinkSpec::Null => SinkSpec::Null,
            SinkSpec::Local(dir) => SinkSpec::Local(dir.join(relative)),
            SinkSpec::S3 { bucket, prefix } => SinkSpec::S3 { bucket: bucket.clone(), prefix: format!("{prefix}/{relative}").trim_matches('/').to_string() },
        }
    }
}

impl std::str::FromStr for SinkSpec {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self> {
        if s == "null" {
            return Ok(SinkSpec::Null);
        }
        if let Some(rest) = s.strip_prefix("s3://") {
            let (bucket, prefix) = rest.split_once('/').unwrap_or((rest, ""));
            if bucket.is_empty() {
                bail!("missing bucket in {s:?}");
            }
            return Ok(SinkSpec::S3 { bucket: bucket.to_string(), prefix: prefix.trim_matches('/').to_string() });
        }
        if let Some(path) = s.strip_prefix("file://") {
            return Ok(SinkSpec::Local(PathBuf::from(path)));
        }
        bail!("unknown sink {s:?}: use null, file:///dir or s3://bucket/prefix")
    }
}

/// The addresses of the hosts connected to, each kept for a while.
///
/// The client asks for a host's addresses every time it opens a connection,
/// and a query that makes a thousand requests opens hundreds at once. A VPC's
/// resolver answers 1,024 packets a second for a network interface and drops
/// the rest, and a question it dropped is asked again five seconds later:
/// the query waits five seconds. Asked once and kept, the addresses are also
/// given out turn about, so the connections spread over them: the client
/// tries them in the order it is given, and S3 gives eight.
///
/// A lookup is a task of its own, and no connection that opens holds
/// anything another waits for. A request is not always polled to its end: a
/// stream of several requests at once leaves them where they are while its
/// reader is busy with what it was last given, and that may be a request of
/// its own. Were the lookup part of the request that first asked, such a
/// reader would wait for addresses that a request it is not polling was in
/// the middle of finding, and never get them.
#[derive(Debug)]
pub struct KeptAddresses {
    kept: Duration,
    hosts: Mutex<HashMap<String, Arc<Host>>>,
}

#[derive(Debug, Default)]
struct Host {
    /// The addresses last found, and when.
    known: Mutex<Option<(Instant, Vec<IpAddr>)>>,
    /// Held across a lookup, and only by the task that makes it, so that of
    /// the connections opening at once one asks and the rest find its answer.
    asking: tokio::sync::Mutex<()>,
    turn: AtomicUsize,
}

impl Host {
    /// The addresses, when they were found no longer than `kept` ago, or at
    /// any time when `stale` will do; the next caller's begin one further on.
    fn addresses(&self, kept: Duration, stale: bool) -> Option<Vec<IpAddr>> {
        let known = self.known.lock().expect("addresses lock");
        let (at, addresses) = known.as_ref()?;
        if !stale && at.elapsed() >= kept {
            return None;
        }
        let first = self.turn.fetch_add(1, Relaxed) % addresses.len();
        Some(addresses[first..].iter().chain(&addresses[..first]).copied().collect())
    }

    /// Ask for the addresses of `host`, unless another did while this waited.
    async fn ask(&self, host: &str, kept: Duration) -> Result<(), String> {
        let _asking = self.asking.lock().await;
        if matches!(&*self.known.lock().expect("addresses lock"), Some((at, _)) if at.elapsed() < kept) {
            return Ok(());
        }
        match tokio::net::lookup_host((host, 0)).await.map(|found| found.map(|address| address.ip()).collect::<Vec<_>>()) {
            Ok(found) if !found.is_empty() => {
                *self.known.lock().expect("addresses lock") = Some((Instant::now(), found));
                Ok(())
            }
            // Addresses that are past their time are better than none.
            _ if self.known.lock().expect("addresses lock").is_some() => Ok(()),
            Ok(_) => Err(format!("{host} has no address")),
            Err(err) => Err(format!("{host}: {err}")),
        }
    }
}

impl KeptAddresses {
    pub fn new(kept: Duration) -> Self {
        KeptAddresses { kept, hosts: Mutex::new(HashMap::new()) }
    }
}

impl DnsResolver for KeptAddresses {
    fn resolve(&self, host: &str) -> DnsFuture {
        let entry = self.hosts.lock().expect("addresses lock").entry(host.to_string()).or_default().clone();
        let (host, kept) = (host.to_string(), self.kept);
        Box::pin(async move {
            if let Some(addresses) = entry.addresses(kept, false) {
                return Ok(addresses);
            }
            let asked = entry.clone();
            let lookup = tokio::spawn(async move { asked.ask(&host, kept).await });
            lookup.await.map_err(|err| format!("looking up a host's addresses: {err}"))??;
            Ok(entry.addresses(kept, true).expect("addresses were just found"))
        })
    }
}

/// How the S3 client is built, where [`Store::open`]'s way does not suit.
#[derive(Debug, Clone)]
pub struct StoreOptions {
    /// Times a failed request is sent again. The client waits 100 ms or
    /// more before each, and says nothing: with none, the failure reaches
    /// the caller.
    pub retries: usize,
    /// The runtime requests are made and their responses read on, when not
    /// the caller's own. A caller that computes on the runtime it reads
    /// from reads late: its sockets wait their turn behind its work.
    pub io: Option<Handle>,
    /// How long a host's addresses are kept, see [`KeptAddresses`]. S3's
    /// own are good for five seconds. `None`: they are asked for with each
    /// connection.
    pub addresses_kept: Option<Duration>,
    /// Connections kept open with nothing to do. Where more requests are
    /// made at once than this, the rest are closed after use and opened
    /// again for the next.
    pub idle_connections: usize,
}

impl Default for StoreOptions {
    fn default() -> Self {
        StoreOptions { retries: 6, io: None, addresses_kept: Some(Duration::from_secs(5)), idle_connections: 256 }
    }
}

/// An object store rooted at the table location, plus the location's URL.
#[derive(Clone, Debug)]
pub struct Store {
    pub store: Arc<dyn ObjectStore>,
    /// Key prefix inside the store ("" for a local directory).
    pub prefix: String,
    /// Fully qualified location, e.g. `s3://bucket/prefix`.
    pub url: String,
    /// The table's place in a catalog, when its current metadata is kept
    /// there and not by the names in its own directory: see
    /// [`crate::catalog`].
    pub pointer: Option<Arc<crate::catalog::Pointer>>,
}

/// The credentials every S3 client of the process signs its requests with:
/// what the first client built fetches them by, given to each one built
/// after it. A client of its own fetches its own, from the instance's
/// metadata service or the cluster's token service, and fetches them again
/// before they run out. A table has a client or two, so a server of
/// hundreds of tables asked for hundreds of credentials as it opened them:
/// of six hundred tables opened at once, thirty were refused there and
/// their requests sent again. The environment says where credentials come
/// from, and it is the same for every client of a process.
static CREDENTIALS: std::sync::Mutex<Option<object_store::aws::AwsCredentialProvider>> = std::sync::Mutex::new(None);

impl Store {
    pub fn open(spec: &SinkSpec, region: &str) -> Result<Option<Store>> {
        Store::open_with(spec, region, &StoreOptions::default())
    }

    pub fn open_with(spec: &SinkSpec, region: &str, options: &StoreOptions) -> Result<Option<Store>> {
        match spec {
            SinkSpec::Null => Ok(None),
            SinkSpec::Local(dir) => {
                std::fs::create_dir_all(dir).with_context(|| format!("create {}", dir.display()))?;
                let dir = dir.canonicalize()?;
                let store = LocalFileSystem::new_with_prefix(&dir)?;
                Store { store: crate::faults::wrap(Arc::new(store))?, prefix: String::new(), url: format!("file://{}", dir.display()), pointer: None }.cataloged().map(Some)
            }
            SinkSpec::S3 { bucket, prefix } => {
                let mut client = ClientOptions::new()
                    .with_timeout(Duration::from_secs(120))
                    .with_connect_timeout(Duration::from_secs(5))
                    .with_pool_max_idle_per_host(options.idle_connections);
                if let Some(kept) = options.addresses_kept {
                    client = client.with_dns_resolver(Arc::new(KeptAddresses::new(kept)));
                }
                let mut builder = AmazonS3Builder::from_env()
                    .with_bucket_name(bucket)
                    .with_region(region)
                    .with_retry(RetryConfig { max_retries: options.retries, retry_timeout: Duration::from_secs(120), ..Default::default() })
                    .with_client_options(client);
                if let Some(io) = &options.io {
                    builder = builder.with_http_connector(SpawnedReqwestConnector::new(io.clone()));
                }
                // Signed with the credentials the process's first client
                // fetches: see [`CREDENTIALS`].
                let mut credentials = CREDENTIALS.lock().expect("the stores' credentials");
                if let Some(credentials) = credentials.as_ref() {
                    builder = builder.with_credentials(credentials.clone());
                }
                let store = builder.build().context("build S3 client")?;
                credentials.get_or_insert_with(|| store.credentials().clone());
                drop(credentials);
                Store { store: crate::faults::wrap(Arc::new(store))?, prefix: prefix.clone(), url: format!("s3://{bucket}/{prefix}"), pointer: None }.cataloged().map(Some)
            }
        }
    }

    /// The same store with the table's place in the catalog the environment
    /// names, when it names one (`SIGLAKE_CATALOG`, see [`crate::catalog`]).
    fn cataloged(self) -> Result<Store> {
        let Some(catalog) = crate::catalog::Catalog::from_env()? else { return Ok(self) };
        let table = match std::env::var("SIGLAKE_CATALOG_TABLE") {
            Ok(name) if !name.trim().is_empty() => crate::catalog::TableName::parse(name.trim())?,
            _ => crate::catalog::TableName::of_location(&self.url)?,
        };
        Ok(self.in_catalog(catalog, table))
    }

    /// The same store for a table whose current metadata `catalog` keeps
    /// under `table`.
    pub fn in_catalog(self, catalog: Arc<crate::catalog::Catalog>, table: crate::catalog::TableName) -> Store {
        Store { pointer: Some(crate::catalog::Pointer::new(catalog, table)), ..self }
    }

    /// The store key for a path relative to the table location.
    pub fn key(&self, relative: &str) -> StorePath {
        if self.prefix.is_empty() {
            StorePath::from(relative)
        } else {
            StorePath::from(format!("{}/{}", self.prefix, relative))
        }
    }

    /// The fully qualified URL for a path relative to the table location.
    pub fn url_for(&self, relative: &str) -> String {
        format!("{}/{}", self.url.trim_end_matches('/'), relative)
    }
}

/// A file a worker has finished encoding.
/// Where a data file's index file is recorded.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum IndexAttach {
    /// Its own object beside the data file, named in the data file's
    /// manifest entry.
    #[default]
    Manifest,
    /// Gathered with the other index files of the commit into one object,
    /// listed in the table's statistics, which is where siglake 0.5 looks.
    Statistics,
}

impl std::str::FromStr for IndexAttach {
    type Err = anyhow::Error;
    fn from_str(s: &str) -> Result<Self> {
        match s {
            "manifest" => Ok(IndexAttach::Manifest),
            "statistics" => Ok(IndexAttach::Statistics),
            other => bail!("unknown --index-attach {other:?}: use manifest or statistics"),
        }
    }
}

impl std::fmt::Display for IndexAttach {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            IndexAttach::Manifest => "manifest",
            IndexAttach::Statistics => "statistics",
        })
    }
}

pub struct FileJob {
    /// Path relative to the table location, e.g. `data/ab12-03-000017.parquet`.
    pub relative_path: String,
    pub bytes: Bytes,
    /// An index file stored before the data file, as (relative path, bytes).
    pub sidecar: Option<(String, Bytes)>,
    /// The file's counts, for the table's aggregates.
    pub summary: Option<FileSummary>,
    pub metadata: Arc<ParquetMetaData>,
    pub rows: u64,
    pub min_ts_ns: i64,
    pub max_ts_ns: i64,
    /// The UTC day every row falls in, counted from 1970-01-01, when the
    /// table is divided by day.
    pub day: Option<i32>,
    /// The segments whose rows are in this file and in the others written
    /// from the same batch. Released once all of them are committed.
    pub tokens: Arc<BatchTokens>,
}

/// A file that is durable in the store and waiting to be committed.
pub struct StoredFile {
    pub relative_path: String,
    pub size: u64,
    /// The stored index file, as (relative path, size).
    pub index: Option<(String, u64)>,
    /// The bytes at the index file's end that hold its directory, see
    /// [`crate::index::index_tail`].
    pub index_tail: u64,
    /// The index file's bytes, when the commit is to store them.
    pub index_blob: Option<Bytes>,
    pub summary: Option<FileSummary>,
    pub metadata: Arc<ParquetMetaData>,
    pub rows: u64,
    pub min_ts_ns: i64,
    pub max_ts_ns: i64,
    pub day: Option<i32>,
    pub tokens: Arc<BatchTokens>,
    /// The file's bytes and its index file's, when they are kept for the
    /// merge of its commit.
    pub kept: Option<(Bytes, Option<Bytes>)>,
    /// The count of those bytes among what waits for a commit, taken off
    /// when the file is committed or let go.
    pub waits: Option<KeptWaiting>,
}

/// What a server may hold for rows that are stored and not yet in their
/// table. A commit that cannot be made, with the catalog away or the store
/// refusing, leaves them waiting for as long as that lasts, and a server
/// goes on taking rows meanwhile, each of them into its log, where they
/// stay until their commit. This keeps what waits within bounds, for all
/// the server's tables together: the bytes of the log behind it, which is
/// what would fill the log's disk, and the bytes of its files kept in
/// memory.
pub struct Waiting {
    /// A permit a MiB of the log behind the batches stored and not yet
    /// committed.
    log: Arc<Semaphore>,
    /// How many permits there are in all.
    most: u32,
    /// Bytes of their files that may be kept in memory for their merges.
    keep_bytes: u64,
}

impl Waiting {
    /// MiB of the log that may be behind what waits where nobody said and
    /// there is no disk of the log to go by.
    pub const MIB: usize = 64 << 10;

    pub fn new(log_mib: usize, keep_bytes: u64) -> Arc<Waiting> {
        let most = log_mib.clamp(1, u32::MAX as usize >> 4) as u32;
        Arc::new(Waiting { log: Arc::new(Semaphore::new(most as usize)), most, keep_bytes })
    }

    /// How many bytes of the log may be behind what waits.
    pub fn most_bytes(&self) -> u64 {
        u64::from(self.most) << 20
    }

    /// A place among what waits for its commit, for a batch with `logged`
    /// bytes of the log behind it. When that would make more of the log
    /// than may be, this waits for batches to be committed: it is asked by
    /// the worker that holds the batch's rows, before any of them is
    /// stored, so the workers come to wait in turn, and then the requests,
    /// and the log grows no further. A batch that has its place can always
    /// be stored whole and committed, whoever else waits for one. Each
    /// counts as a MiB at the least, for what a waiting file holds in
    /// memory however small it is, and as no more than all there is, so
    /// that one greater than that is written when nothing else waits.
    fn place(&self, logged: u64, rt: &Handle, metrics: &Arc<Metrics>) -> Place {
        let permits = logged.div_ceil(1 << 20).clamp(1, u64::from(self.most)) as u32;
        let wait = Instant::now();
        let permit = rt.block_on(self.log.clone().acquire_many_owned(permits)).expect("the places are there for as long as the server runs");
        metrics.uncommitted_wait_ns.fetch_add(wait.elapsed().as_nanos() as u64, Relaxed);
        metrics.uncommitted_batches.fetch_add(1, Relaxed);
        metrics.uncommitted_log_bytes.fetch_add(logged, Relaxed);
        Place { metrics: metrics.clone(), logged, _permit: permit }
    }

    /// Count `bytes` of a file that waits for its commit as kept in
    /// memory, unless that would be more than may be: the file then waits
    /// without them, and its merge reads them from the store.
    fn keeps(&self, bytes: u64, metrics: &Arc<Metrics>) -> Option<KeptWaiting> {
        if metrics.uncommitted_kept_bytes.fetch_add(bytes, Relaxed) + bytes > self.keep_bytes {
            metrics.uncommitted_kept_bytes.fetch_sub(bytes, Relaxed);
            return None;
        }
        Some(KeptWaiting { metrics: metrics.clone(), bytes })
    }
}

/// A batch's place among those that wait for their commit, given back when
/// this is dropped.
pub struct Place {
    metrics: Arc<Metrics>,
    logged: u64,
    _permit: OwnedSemaphorePermit,
}

impl Drop for Place {
    fn drop(&mut self) {
        self.metrics.uncommitted_batches.fetch_sub(1, Relaxed);
        self.metrics.uncommitted_log_bytes.fetch_sub(self.logged, Relaxed);
    }
}

/// The count of a waiting file's bytes kept in memory, taken off when this
/// is dropped.
pub struct KeptWaiting {
    metrics: Arc<Metrics>,
    bytes: u64,
}

impl Drop for KeptWaiting {
    fn drop(&mut self) {
        self.metrics.uncommitted_kept_bytes.fetch_sub(self.bytes, Relaxed);
    }
}

pub struct Uploader {
    rt: Handle,
    store: Option<Store>,
    slots: Arc<Semaphore>,
    metrics: Arc<Metrics>,
    done: flume::Sender<StoredFile>,
    multipart_threshold: usize,
    part_bytes: usize,
    part_concurrency: usize,
    index_attach: IndexAttach,
    keep: bool,
    waiting: Arc<Waiting>,
}

#[derive(Debug, Clone)]
pub struct UploadOptions {
    /// Hand each stored file's bytes on with it, for merging.
    pub keep: bool,
    pub index_attach: IndexAttach,
    /// Files being uploaded at once before workers block.
    pub max_in_flight: usize,
    /// Files larger than this use a multipart upload.
    pub multipart_threshold: usize,
    pub part_bytes: usize,
    pub part_concurrency: usize,
}

impl Default for UploadOptions {
    fn default() -> Self {
        UploadOptions { keep: false, index_attach: IndexAttach::Manifest, max_in_flight: 32, multipart_threshold: 64 << 20, part_bytes: 16 << 20, part_concurrency: 8 }
    }
}

impl Uploader {
    pub fn new(
        rt: Handle,
        store: Option<Store>,
        opts: &UploadOptions,
        metrics: Arc<Metrics>,
        done: flume::Sender<StoredFile>,
        waiting: Arc<Waiting>,
    ) -> Self {
        metrics.uncommitted_log_limit_bytes.store(waiting.most_bytes(), Relaxed);
        Uploader {
            rt,
            store,
            slots: Arc::new(Semaphore::new(opts.max_in_flight)),
            metrics,
            done,
            multipart_threshold: opts.multipart_threshold,
            part_bytes: opts.part_bytes,
            part_concurrency: opts.part_concurrency,
            index_attach: opts.index_attach,
            keep: opts.keep,
            waiting,
        }
    }

    /// A place among what waits for its commit, for a batch with `logged`
    /// bytes of the log behind it, before its files are queued. Called
    /// from worker threads; blocks while as much waits as may ([`Waiting`]).
    pub fn place(&self, logged: u64) -> Place {
        self.waiting.place(logged, &self.rt, &self.metrics)
    }

    pub fn store(&self) -> Option<&Store> {
        self.store.as_ref()
    }

    /// Queue a file for upload. Called from worker threads; blocks while the
    /// upload queue is full.
    pub fn submit(&self, job: FileJob) {
        let wait = Instant::now();
        let permit = self.rt.block_on(self.slots.clone().acquire_owned()).expect("upload semaphore closed");
        self.metrics.upload_wait_ns.fetch_add(wait.elapsed().as_nanos() as u64, Relaxed);

        let store = self.store.clone();
        let metrics = self.metrics.clone();
        let done = self.done.clone();
        let (threshold, part_bytes, part_concurrency) = (self.multipart_threshold, self.part_bytes, self.part_concurrency);
        let (keep, waiting) = (self.keep, self.waiting.clone());
        metrics.uploads_in_flight.fetch_add(1, Relaxed);
        // With the index listed in the table's statistics, its bytes go to
        // the committer instead of into an object of their own.
        let mut job = job;
        let index_blob = match self.index_attach {
            IndexAttach::Statistics => job.sidecar.take().map(|(_, bytes)| bytes),
            IndexAttach::Manifest => None,
        };
        self.rt.spawn(async move {
            let started = Instant::now();
            let size = job.bytes.len() as u64;
            if let Some(store) = &store {
                // The index first, so a data file is never visible without it.
                let objects = job.sidecar.iter().map(|(path, bytes)| (path.as_str(), bytes)).chain([(job.relative_path.as_str(), &job.bytes)]);
                for (path, bytes) in objects {
                    let key = store.key(path);
                    let mut attempt = 0u32;
                    loop {
                        let result = if bytes.len() > threshold {
                            put_multipart(store, &key, bytes.clone(), part_bytes, part_concurrency).await
                        } else {
                            store.store.put(&key, PutPayload::from(bytes.clone())).await.map(|_| ()).map_err(Into::into)
                        };
                        match result {
                            Ok(()) => break,
                            Err(err) => {
                                // The client already retries transient failures.
                                // Keep trying here too: the rows are acknowledged
                                // and this is the only copy outside the WAL.
                                attempt += 1;
                                metrics.upload_retries.fetch_add(1, Relaxed);
                                eprintln!("upload {key} failed (attempt {attempt}): {err:#}");
                                tokio::time::sleep(Duration::from_millis(200 * u64::from(attempt.min(25)))).await;
                            }
                        }
                    }
                }
            }
            metrics.upload_ns.fetch_add(started.elapsed().as_nanos() as u64, Relaxed);
            metrics.files_uploaded.fetch_add(1, Relaxed);
            metrics.rows_uploaded.fetch_add(job.rows, Relaxed);
            metrics.bytes_uploaded.fetch_add(size, Relaxed);
            metrics.uploads_in_flight.fetch_sub(1, Relaxed);
            drop(permit);
            // Kept for its merge while there is room among what waits
            // for a commit: a commit that cannot be made is not to fill the
            // server's memory with the files that wait for it.
            let waits = match keep {
                true => waiting.keeps(size + job.sidecar.as_ref().map_or(0, |(_, bytes)| bytes.len() as u64), &metrics),
                false => None,
            };
            let kept = waits.is_some().then(|| (job.bytes.clone(), job.sidecar.as_ref().map(|(_, bytes)| bytes.clone())));
            let index_tail = job.sidecar.as_ref().map_or(0, |(_, bytes)| crate::index::index_tail(bytes));
            let _ = done.send(StoredFile {
                relative_path: job.relative_path,
                size,
                index: job.sidecar.map(|(path, bytes)| (path, bytes.len() as u64)),
                index_tail,
                index_blob,
                summary: job.summary,
                metadata: job.metadata,
                rows: job.rows,
                min_ts_ns: job.min_ts_ns,
                max_ts_ns: job.max_ts_ns,
                day: job.day,
                tokens: job.tokens,
                kept,
                waits,
            });
        });
    }
}

pub(crate) async fn put_multipart(store: &Store, key: &StorePath, bytes: Bytes, part_bytes: usize, concurrency: usize) -> Result<()> {
    let upload = store.store.put_multipart(key).await?;
    let mut writer = WriteMultipart::new_with_chunk_size(upload, part_bytes);
    let mut offset = 0;
    while offset < bytes.len() {
        let end = (offset + part_bytes).min(bytes.len());
        writer.wait_for_capacity(concurrency).await?;
        writer.put(bytes.slice(offset..end));
        offset = end;
    }
    writer.finish().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn what_waits_for_a_commit_is_held_within_bounds() {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
        let metrics = Arc::new(Metrics::default());
        // Four MiB of the log may be behind what waits. Two batches take
        // them, the second by a byte more than a MiB, and a third, which
        // counts as a MiB though it has none, waits until one is committed.
        let waiting = Waiting::new(4, 1000);
        let (first, second) = (waiting.place(2 << 20, rt.handle(), &metrics), waiting.place((1 << 20) + 1, rt.handle(), &metrics));
        assert_eq!((metrics.uncommitted_batches.load(Relaxed), metrics.uncommitted_log_bytes.load(Relaxed)), (2, (3 << 20) + 1));
        let (handle, metrics_there, waiting_there) = (rt.handle().clone(), metrics.clone(), waiting.clone());
        let third = std::thread::spawn(move || drop(waiting_there.place(0, &handle, &metrics_there)));
        std::thread::sleep(Duration::from_millis(100));
        assert!(!third.is_finished(), "a third batch had a place with the log's share taken");
        drop(first);
        third.join().unwrap();
        drop(second);
        assert_eq!((metrics.uncommitted_batches.load(Relaxed), metrics.uncommitted_log_bytes.load(Relaxed)), (0, 0));
        assert!(metrics.uncommitted_wait_ns.load(Relaxed) >= 50_000_000);
        // One with more of the log behind it than may wait at all is
        // written when nothing else waits.
        drop(waiting.place(1 << 40, rt.handle(), &metrics));
        assert_eq!(metrics.uncommitted_log_bytes.load(Relaxed), 0);
        // The bytes kept of files that wait are counted up to the most and
        // not past it, and taken off when a file waits no longer.
        let one = waiting.keeps(600, &metrics).expect("room for 600 of 1000");
        assert!(waiting.keeps(600, &metrics).is_none());
        let other = waiting.keeps(400, &metrics).expect("room for 400 more");
        assert_eq!(metrics.uncommitted_kept_bytes.load(Relaxed), 1000);
        drop((one, other));
        assert_eq!(metrics.uncommitted_kept_bytes.load(Relaxed), 0);
    }

    /// When the addresses of `localhost` were found.
    fn asked_at(addresses: &KeptAddresses) -> Instant {
        addresses.hosts.lock().unwrap()["localhost"].known.lock().unwrap().as_ref().unwrap().0
    }

    #[tokio::test]
    async fn a_lookup_ends_though_who_asked_is_left_waiting() {
        let addresses = KeptAddresses::new(Duration::from_secs(60));
        // The first to ask is polled once and then left where it is, as a
        // request is that a stream holds while the stream's reader is busy.
        let mut first = addresses.resolve("localhost");
        tokio::select! {
            biased;
            _ = &mut first => {}
            _ = std::future::ready(()) => {}
        }
        // The next to ask gets its answer all the same.
        let second = tokio::time::timeout(Duration::from_secs(20), addresses.resolve("localhost")).await.expect("a lookup that waits for nobody");
        assert!(!second.unwrap().is_empty());
        assert!(!first.await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn kept_addresses_are_asked_for_once_and_given_out_turn_about() {
        let addresses = KeptAddresses::new(Duration::from_secs(60));
        let first = addresses.resolve("localhost").await.unwrap();
        assert!(!first.is_empty());
        let asked = asked_at(&addresses);
        let second = addresses.resolve("localhost").await.unwrap();
        // The same addresses, starting one further on, from the same lookup.
        let mut turned = first.clone();
        turned.rotate_left(1 % first.len());
        assert_eq!(second, turned);
        assert_eq!(asked_at(&addresses), asked);

        // Kept for no time, they are asked for again.
        let addresses = KeptAddresses::new(Duration::ZERO);
        addresses.resolve("localhost").await.unwrap();
        let asked = asked_at(&addresses);
        addresses.resolve("localhost").await.unwrap();
        assert!(asked_at(&addresses) > asked);

        assert!(KeptAddresses::new(Duration::from_secs(60)).resolve("no-such-host.invalid").await.is_err());
    }
}
