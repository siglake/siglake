//! Where finished Parquet files go: nowhere, a local directory, S3, or
//! Google Cloud Storage.
//!
//! Workers hand encoded files to the [`Uploader`] and move on. Uploads run on
//! a small shared I/O runtime; a semaphore bounds how many are in flight, and
//! a worker that finds it full blocks. That is the one place object-store
//! throughput pushes back on the CPU pipeline.

use std::collections::HashMap;
use std::net::IpAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use bytes::Bytes;
use futures_util::future::BoxFuture;
use object_store::aws::AmazonS3Builder;
use object_store::gcp::GoogleCloudStorageBuilder;
use object_store::client::{DnsFuture, DnsResolver, SpawnedReqwestConnector};
use object_store::local::LocalFileSystem;
use object_store::path::Path as StorePath;
use object_store::{Attribute, Attributes, ClientOptions, GetOptions, ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload, RetryConfig, UpdateVersion, WriteMultipart};
use parquet::file::metadata::ParquetMetaData;
use tokio::runtime::Handle;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
// The clock the names written again are kept by ([`Rewrites`]): the system's, which a test can hold still.
use tokio::time::Instant as Moment;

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
    /// `gs://bucket/prefix`: a bucket of Google Cloud Storage.
    Gcs { bucket: String, prefix: String },
}

impl SinkSpec {
    /// The location `relative` under this one.
    pub fn child(&self, relative: &str) -> SinkSpec {
        match self {
            SinkSpec::Null => SinkSpec::Null,
            SinkSpec::Local(dir) => SinkSpec::Local(dir.join(relative)),
            SinkSpec::S3 { bucket, prefix } => SinkSpec::S3 { bucket: bucket.clone(), prefix: format!("{prefix}/{relative}").trim_matches('/').to_string() },
            SinkSpec::Gcs { bucket, prefix } => SinkSpec::Gcs { bucket: bucket.clone(), prefix: format!("{prefix}/{relative}").trim_matches('/').to_string() },
        }
    }
}

impl std::str::FromStr for SinkSpec {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self> {
        if s == "null" {
            return Ok(SinkSpec::Null);
        }
        for (scheme, google) in [("s3://", false), ("gs://", true)] {
            let Some(rest) = s.strip_prefix(scheme) else { continue };
            let (bucket, prefix) = rest.split_once('/').unwrap_or((rest, ""));
            if bucket.is_empty() {
                bail!("missing bucket in {s:?}");
            }
            let (bucket, prefix) = (bucket.to_string(), prefix.trim_matches('/').to_string());
            return Ok(if google { SinkSpec::Gcs { bucket, prefix } } else { SinkSpec::S3 { bucket, prefix } });
        }
        if let Some(path) = s.strip_prefix("file://") {
            return Ok(SinkSpec::Local(PathBuf::from(path)));
        }
        bail!("unknown sink {s:?}: use null, file:///dir, s3://bucket/prefix or gs://bucket/prefix")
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

/// How the store's client is built, for S3 or Google Cloud Storage, where
/// [`Store::open`]'s way does not suit.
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
    /// Fully qualified location, e.g. `s3://bucket/prefix` or
    /// `gs://bucket/prefix`.
    pub url: String,
    /// The table's place in a catalog, when its current metadata is kept
    /// there and not by the names in its own directory: see
    /// [`crate::catalog`].
    pub pointer: Option<Arc<crate::catalog::Pointer>>,
    /// How an object is written whose name every commit writes again, where
    /// it is not written as any object is: see [`Store::rewrite`]. `None`
    /// for S3 and for a directory.
    pub again: Option<Arc<Rewrites>>,
}

/// Google Cloud Storage takes about one write a second to one name and
/// refuses the rest (429). Its client sends a refused request again, later
/// each time, and a commit waited so for the names every commit writes
/// again, where versions came faster than one a second. Nothing needs such
/// a write at once, since a reader looks past what those names say. So a
/// handle sends one write of such a name at a time, and no two within
/// 1.2 s. One asked for sooner, or while another is on its way, or that
/// the store did not take or did not answer in time, is put off: a task
/// sends what the name is to hold, the newest asked, when the name's time
/// has come, with nobody waiting, and sends it again at that pace for as
/// long as the store refuses it, a minute at the most.
///
/// Two programs that write one table each keep to that, and nothing of
/// theirs orders the two: a write of the one could land over a newer write
/// of the other, and a request given up could land later still. The store
/// orders them. Every write is sent on a condition, that the name still
/// holds what this handle last saw it hold (its generation), so a write
/// that comes over anything else is refused, however late it lands.
/// Refused so, the handle reads the name. Where it holds the writing of
/// this version of the table, or of a later version that the table has,
/// the write is done with; else it is sent again over what was read. So a
/// name never goes from one version of the table to an earlier one,
/// whoever writes it. While versions keep coming it is behind the newest
/// by the pace and by what the store refuses meanwhile, and two writers'
/// writes are each refused the oftener for the other's: what was measured
/// is in docs/running.md, "Google Cloud Storage".
#[derive(Debug)]
pub struct Rewrites {
    /// The same bucket through a client that sends a request once. Where
    /// such writes are waited for (`waits`), the store's own client, which
    /// sends again what is refused for there being too many.
    by: Arc<dyn ObjectStore>,
    /// Whether whoever asks for such a write waits for it, as for any
    /// object's: `SIGLAKE_GCS_REWRITES=wait`, for measuring the one way
    /// beside the other.
    waits: bool,
    /// The names written so, each as it stands.
    names: Mutex<HashMap<StorePath, Name>>,
    /// This handle's tasks still sending writes that were put off.
    tasks: AtomicU64,
}

/// The version of the table that a writing of such a name is of, and how
/// one writing is told from another.
#[derive(Clone, Copy, Debug)]
pub struct Version {
    /// The table's version the writing is of.
    pub of: u64,
    /// The table's own id (`table-uuid`), where whoever writes knows it.
    /// It goes on the object beside the version, and a name found holding
    /// another table's writing is written over whatever version that is
    /// of: a table made where another was is not held up by what the other
    /// left.
    pub table: Option<uuid::Uuid>,
    /// The version that bytes found under the name are of, if they say:
    /// for a writing that does not say on the object itself, made by a
    /// program from before these were written there.
    pub read: fn(&[u8]) -> Option<u64>,
    /// Whether the table has a version, in one request: asked where a name
    /// is found holding a later version and it is not said whose. A name
    /// holding a later version than the table has was left by a table that
    /// was there before, and is written over.
    pub has: fn(Store, u64) -> BoxFuture<'static, Result<bool>>,
}

/// What a writing of such a name says of itself on the object, beside its
/// bytes, as the object's own metadata (`x-goog-meta-siglake-version` and
/// `-table` in Google Cloud Storage): the table's version it is of, and
/// the table's id. A writer that finds another's writing there asks for
/// the object's head and need not fetch its bytes, which for a file list
/// grow with the table, nor be able to read them. And where the version
/// has no such object, that the writing holds nothing
/// (`x-goog-meta-siglake-holds: nothing`): it has no bytes, which is what a
/// reader goes by.
const SAYS_VERSION: &str = "siglake-version";
const SAYS_TABLE: &str = "siglake-table";
const SAYS_HOLDS: &str = "siglake-holds";

/// A writing of such a name as a read finds it.
#[derive(Debug)]
struct Seen {
    /// Which writing of the name.
    version: UpdateVersion,
    /// The table's version it is of, if it says: on the object, or else in
    /// its bytes.
    rank: Option<u64>,
    /// The table it is of, if the object says.
    table: Option<uuid::Uuid>,
}

/// How a writing of such a name is sent: on `mode`, and saying on the
/// object which version of which table it is of.
fn put_options(mode: PutMode, version: &Version, nothing: bool) -> PutOptions {
    let mut attributes = Attributes::new();
    attributes.insert(Attribute::Metadata(SAYS_VERSION.into()), version.of.to_string().into());
    if nothing {
        attributes.insert(Attribute::Metadata(SAYS_HOLDS.into()), "nothing".into());
    }
    if let Some(table) = version.table {
        attributes.insert(Attribute::Metadata(SAYS_TABLE.into()), table.to_string().into());
    }
    PutOptions { mode, attributes, ..Default::default() }
}

/// One name that every commit writes again.
#[derive(Debug, Default)]
struct Name {
    /// Held by whoever is sending a write of the name: what this handle
    /// knows of it.
    gate: Arc<tokio::sync::Mutex<Known>>,
    /// What the name is to hold next, where a write of it was put off: the
    /// newest asked.
    waiting: Option<Owed>,
    /// Whether a task is there to send what waits.
    writer: bool,
    /// The version of the writing that task is sending now.
    in_hand: Option<u64>,
    /// The version the name was said to be left behind at, when a wait for
    /// it ran out: so that it is said once.
    said_left: Option<u64>,
    /// Whoever holds the handle has found the name other than the handle
    /// knows it ([`Store::look_again`]): the next go at it asks first what
    /// is there. Kept here and not with what is known of the name, which
    /// a go under way holds for as long as the store takes to answer.
    look: bool,
}

/// What a handle knows of such a name.
#[derive(Debug)]
struct Known {
    /// When the store last answered a write of the name, or was last given
    /// up waiting for.
    last: Option<Moment>,
    /// What the name held when this handle last wrote or read it. `None`:
    /// nothing.
    there: Option<UpdateVersion>,
    /// The table's version that writing is of, if it said.
    rank: Option<u64>,
    /// This handle's own last writing of it.
    mine: Option<UpdateVersion>,
    /// Whether the next write begins by reading the name: nothing is known
    /// of it yet, or another's writing was met there, or a write went
    /// unanswered.
    look: bool,
    /// The store has taken no write of the name from this handle since
    /// then. `None`: the last go at it ended with the name holding what
    /// was asked, or a later writing.
    failing: Option<Failing>,
    /// A writing of this version was sent and not answered in the time
    /// given: it may land yet, and where the name is found holding that
    /// version, it has, and the writing is this handle's own.
    adrift: Option<u64>,
}

impl Default for Known {
    fn default() -> Known {
        Known { last: None, there: None, rank: None, mine: None, look: true, failing: None, adrift: None }
    }
}

/// A name the store is taking no write of.
#[derive(Debug)]
struct Failing {
    /// When the first go failed that none that succeeded has followed. It
    /// is the name's time and not a version's: a later version asked for
    /// does not begin it again.
    since: Moment,
    /// When it was last said that the name is behind.
    said: Option<Moment>,
    /// What the last go failed with.
    error: String,
}

impl Known {
    /// Whether the name, as this handle knows it to stand, needs nothing
    /// done to it for `asked`: it holds a writing of that version or a
    /// later one, which this handle wrote or read, having met no other
    /// since.
    fn holds(&self, asked: &Asked) -> bool {
        self.there.is_some() && self.rank.is_some_and(|holds| holds >= asked.version.of)
    }

    /// Where the name has taken no write for as long as one is owed, say
    /// so, with what the last go failed with, and count it: when a go at
    /// it has just failed or a write that failed is given up, and no
    /// sooner after the last saying than as long again.
    fn behind(&mut self, key: &StorePath, version: u64) {
        let Some(failing) = self.failing.as_mut().filter(|failing| failing.since.elapsed() >= REWRITE_OWED_FOR) else { return };
        if failing.said.is_none_or(|said| said.elapsed() >= REWRITE_OWED_FOR) {
            failing.said = Some(Moment::now());
            COUNTED.given_up.fetch_add(1, Relaxed);
            eprintln!("{key} has taken no write for {:.0?} and is behind the table, which is at version {version} or later: {}", failing.since.elapsed(), failing.error);
        }
    }

    /// A go at the name has failed, with `error`.
    fn failed(&mut self, error: String) {
        match &mut self.failing {
            Some(failing) => failing.error = error,
            None => self.failing = Some(Failing { since: Moment::now(), said: None, error }),
        }
    }
}

/// What such a name is to hold: the bytes, and the table's version they are
/// of. `nothing`: that version of the table has no such object, and the
/// name is to say so, in a writing of no bytes that says on the object that
/// it holds nothing. It is a writing of its version like any other, sent on
/// the same condition, and is written over by a later version's as theirs
/// are: the store takes a name away on no condition, so a name is never
/// taken away here.
#[derive(Clone, Debug)]
struct Asked {
    body: Bytes,
    version: Version,
    nothing: bool,
}

/// One that waits to be sent.
#[derive(Debug)]
struct Owed {
    asked: Asked,
    /// Whether it was sent, and the send failed. Else it was put off, and
    /// has not been sent.
    tried: bool,
}

/// How far apart two writes of such a name are kept.
const REWRITES_APART: Duration = Duration::from_millis(if cfg!(test) { 150 } else { 1200 });

/// How long a commit waits for the write of such a name that it sends at
/// once. Past that the write is the task's, and the commit goes on.
const REWRITE_AT_ONCE: Duration = Duration::from_millis(if cfg!(test) { 100 } else { 500 });

/// How long the task waits for the store's answer to one request.
const REWRITE_ANSWER: Duration = Duration::from_secs(if cfg!(test) { 2 } else { 10 });

/// For how long a write that the store did not take is sent again, at the
/// pace, counted from the first go at the name that failed with none that
/// succeeded since: then it is given up, and the name is behind until a
/// later commit's write is taken. That is said and counted when a go at the
/// name has just failed or a write that failed is given up, and no sooner
/// after the last saying than such a time again. A later write asked for
/// meanwhile is sent once, at the pace, and does not begin the time again.
const REWRITE_OWED_FOR: Duration = Duration::from_secs(if cfg!(test) { 12 } else { 60 });

/// How many times a write that is waited for is sent again where each time
/// another's write came between its reading of the name and its own.
const REWRITE_WAITED_GOES: usize = 8;

/// What became of the writes of such names in this process.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct RewriteCounts {
    /// Writes handed to the task, not sent at once or not taken at once.
    pub put_off: u64,
    /// Requests that write a name; that ask for a name's head, which says
    /// what writing it holds; and that read a name's bytes, with the bytes
    /// read, where the head did not say.
    pub puts: u64,
    pub heads: u64,
    pub gets: u64,
    pub get_bytes: u64,
    /// Requests asking whether the table has a version a name was found to
    /// hold.
    pub asked_of_the_table: u64,
    /// Writes the store refused because the name no longer held what this
    /// handle last saw there: another had written it.
    pub refused_for_anothers: u64,
    /// Writes the store refused for there being too many.
    pub refused_for_too_many: u64,
    /// Writes done with unsent: the name held that version or a later one.
    pub skipped: u64,
    /// Sends of a write that an earlier send had failed.
    pub sent_again: u64,
    /// Writes sent at once that the store had not answered in time for the
    /// commit.
    pub late: u64,
    /// Times a name was found to have taken no write for as long as one is
    /// owed, and once more for each such time that it lasted.
    pub given_up: u64,
    /// Names left behind the table at a table's close or a program's end:
    /// a write of the name was still to be sent when the wait for it ran
    /// out, or when the program's runtime ended with no wait.
    pub left: u64,
}

#[derive(Debug)]
struct Counted {
    put_off: AtomicU64,
    puts: AtomicU64,
    heads: AtomicU64,
    gets: AtomicU64,
    get_bytes: AtomicU64,
    asked_of_the_table: AtomicU64,
    refused_for_anothers: AtomicU64,
    refused_for_too_many: AtomicU64,
    skipped: AtomicU64,
    sent_again: AtomicU64,
    late: AtomicU64,
    given_up: AtomicU64,
    left: AtomicU64,
}

static COUNTED: Counted = Counted {
    put_off: AtomicU64::new(0),
    puts: AtomicU64::new(0),
    heads: AtomicU64::new(0),
    gets: AtomicU64::new(0),
    get_bytes: AtomicU64::new(0),
    asked_of_the_table: AtomicU64::new(0),
    refused_for_anothers: AtomicU64::new(0),
    refused_for_too_many: AtomicU64::new(0),
    skipped: AtomicU64::new(0),
    sent_again: AtomicU64::new(0),
    late: AtomicU64::new(0),
    given_up: AtomicU64::new(0),
    left: AtomicU64::new(0),
};

/// The tasks still sending writes that were put off, of every handle of the
/// process: each handle counts its own as well ([`Rewrites::tasks`]).
static REWRITES_WAITING: AtomicU64 = AtomicU64::new(0);

/// Every handle of the process that writes such names, while it lasts.
static HANDLES: Mutex<Vec<std::sync::Weak<Rewrites>>> = Mutex::new(Vec::new());

/// The task that sends what waits for one name, until nothing does.
struct Writer {
    of: Arc<Rewrites>,
    key: StorePath,
    /// Until it has said, with the names held, that it is done.
    there: bool,
}

impl Writer {
    /// It has said, with the names held, that nothing waits for it.
    fn done(&mut self) {
        self.there = false;
    }
}

impl Drop for Writer {
    fn drop(&mut self) {
        REWRITES_WAITING.fetch_sub(1, Relaxed);
        self.of.tasks.fetch_sub(1, Relaxed);
        // Gone before it was done, its runtime ending under it: the name is
        // another's to send, and what waited goes with the next one asked.
        // A program that ends so leaves the name behind the table, and
        // that is said: every program that commits and ends is to wait for
        // these writes first ([`settling`]), and one that does not is told
        // of here.
        if self.there {
            if let Ok(mut names) = self.of.names.lock() {
                if let Some(name) = names.get_mut(&self.key) {
                    name.writer = false;
                    let left = name.in_hand.take().into_iter().chain(name.waiting.as_ref().map(|owed| owed.asked.version.of)).max();
                    if let Some(version) = left.filter(|version| name.said_left != Some(*version)) {
                        name.said_left = Some(version);
                        COUNTED.left.fetch_add(1, Relaxed);
                        eprintln!("{} was not written as of version {version}: the program ended before the write, which had been put off, was sent, and the name is behind until the next commit", self.key);
                    }
                }
            }
        }
    }
}

/// Whether the store refused a write because the name did not hold what the
/// write was to come over.
fn anothers(err: &object_store::Error) -> bool {
    matches!(err, object_store::Error::Precondition { .. } | object_store::Error::AlreadyExists { .. })
}

/// Whether `err` is this module's own, for a request the store did not
/// answer in the time given ([`within`]).
fn unanswered(err: &object_store::Error) -> bool {
    matches!(err, object_store::Error::Generic { store: "rewrite", source } if source.to_string().starts_with("no answer"))
}

/// Whether two sightings of a name are of one writing of it: by the
/// store's generation where it gives one, else by the entity tag.
fn same(one: &UpdateVersion, other: &UpdateVersion) -> bool {
    match (&one.version, &other.version) {
        (Some(one), Some(other)) => one == other,
        _ => one.e_tag.is_some() && one.e_tag == other.e_tag,
    }
}

/// How long the store is given for one request: `answer` where one is
/// given, and no longer than until `until`.
fn left(answer: Option<Duration>, until: Option<Moment>) -> Option<Duration> {
    let Some(until) = until else { return answer };
    let left = until.saturating_duration_since(Moment::now());
    Some(answer.map_or(left, |answer| answer.min(left)))
}

/// `asked` of the store, for no longer than `answer` where one is given.
async fn within<T>(answer: Option<Duration>, asked: impl std::future::Future<Output = object_store::Result<T>>) -> object_store::Result<T> {
    let Some(answer) = answer else { return asked.await };
    if answer.is_zero() {
        return Err(object_store::Error::Generic { store: "rewrite", source: "the time the write is owed for was over before it could be sent".into() });
    }
    match tokio::time::timeout(answer, asked).await {
        Ok(answered) => answered,
        Err(_) => Err(object_store::Error::Generic { store: "rewrite", source: format!("no answer within {answer:?}").into() }),
    }
}

impl Rewrites {
    fn new(once: Arc<dyn ObjectStore>) -> Rewrites {
        Rewrites { by: once, waits: false, names: Mutex::new(HashMap::new()), tasks: AtomicU64::new(0) }
    }

    /// This handle as stores share it, known to the process: for what is
    /// said of the names still to be written when a program ends.
    fn shared(self) -> Arc<Rewrites> {
        let shared = Arc::new(self);
        let mut handles = HANDLES.lock().expect("the handles that write names again");
        handles.retain(|handle| handle.strong_count() > 0);
        handles.push(Arc::downgrade(&shared));
        shared
    }

    /// Say and count the names still to be written: for a wait of `waited`
    /// that has run out. Each is said once for a version.
    fn say_left(&self, waited: Duration) {
        let mut names = self.names.lock().expect("the names written again");
        for (key, name) in names.iter_mut() {
            let left = name.in_hand.into_iter().chain(name.waiting.as_ref().map(|owed| owed.asked.version.of)).max();
            let Some(version) = left.filter(|version| name.said_left != Some(*version)) else { continue };
            name.said_left = Some(version);
            COUNTED.left.fetch_add(1, Relaxed);
            // What the store last said of it, if nothing is sending it at this moment.
            let why = name.gate.try_lock().ok().and_then(|known| known.failing.as_ref().map(|failing| format!(": {}", failing.error))).unwrap_or_default();
            eprintln!("{key} was not written as of version {version} in the {waited:?} waited for it, and is behind the table{why}");
        }
    }

    /// The same where a write is waited for, by a client that sends again
    /// what the store refuses for there being too many.
    fn waited_for(by: Arc<dyn ObjectStore>) -> Rewrites {
        Rewrites { by, waits: true, names: Mutex::new(HashMap::new()), tasks: AtomicU64::new(0) }
    }

    /// What the name holds: which writing of it, and the table's version
    /// that is of. `None` where the name is not there. The object's head
    /// is asked for, which says; where it does not, the writing is from
    /// before a program said so there, and its bytes are read for
    /// `in_bytes` to tell.
    async fn read(&self, key: &StorePath, in_bytes: fn(&[u8]) -> Option<u64>) -> object_store::Result<Option<Seen>> {
        COUNTED.heads.fetch_add(1, Relaxed);
        let head = match self.by.get_opts(key, GetOptions::new().with_head(true)).await {
            Ok(head) => head,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(err) => return Err(err),
        };
        let says = |what: &'static str| head.attributes.get(&Attribute::Metadata(what.into())).map(|said| said.as_ref().to_string());
        if let Some(rank) = says(SAYS_VERSION).and_then(|version| version.parse().ok()) {
            let version = UpdateVersion { e_tag: head.meta.e_tag.clone(), version: head.meta.version.clone() };
            return Ok(Some(Seen { version, rank: Some(rank), table: says(SAYS_TABLE).and_then(|table| table.parse().ok()) }));
        }
        drop(head);
        COUNTED.gets.fetch_add(1, Relaxed);
        match self.by.get(key).await {
            Ok(got) => {
                // The writing these bytes are of: it may be a later one
                // than the head was of, and one that says its version on
                // the object where the earlier did not. What it says
                // there is gone by first, and its bytes only where it
                // says nothing: a writing of no bytes, which says that
                // its version has no list, has no version in its bytes.
                let version = UpdateVersion { e_tag: got.meta.e_tag.clone(), version: got.meta.version.clone() };
                let says = |what: &'static str| got.attributes.get(&Attribute::Metadata(what.into())).map(|said| said.as_ref().to_string());
                let (rank, table) = (says(SAYS_VERSION).and_then(|version| version.parse().ok()), says(SAYS_TABLE).and_then(|table| table.parse().ok()));
                let bytes = got.bytes().await?;
                COUNTED.get_bytes.fetch_add(bytes.len() as u64, Relaxed);
                Ok(Some(Seen { version, rank: rank.or_else(|| in_bytes(&bytes)), table }))
            }
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(err) => Err(err),
        }
    }

    /// One go at having `key` hold `asked` or a later writing: `Ok` when it
    /// does. The name is read first where this handle does not know what
    /// it holds, and again where the store refuses the write for another's
    /// having come between; refused so twice, the go has failed, as it has
    /// where the store did not take the write, or did not answer a request
    /// within `answer` or by `until`. How the go ended is kept with what is
    /// known of the name: see [`Failing`].
    async fn send(&self, store: &Store, key: &StorePath, asked: &Asked, known: &mut Known, answer: Option<Duration>, until: Option<Moment>) -> object_store::Result<()> {
        // Asked to look again since the last go: this one asks first what is there.
        if self.names.lock().expect("the names written again").get_mut(key).is_some_and(|name| std::mem::take(&mut name.look)) {
            known.look = true;
        }
        let went = self.go(store, key, asked, known, answer, until).await;
        match &went {
            Ok(()) => known.failing = None,
            Err(err) => known.failed(err.to_string()),
        }
        went
    }

    async fn go(&self, store: &Store, key: &StorePath, asked: &Asked, known: &mut Known, answer: Option<Duration>, until: Option<Moment>) -> object_store::Result<()> {
        let mut refused = None;
        for _ in 0..2 {
            // Whether the name was read and held a writing that is not this handle's last: another writes it too.
            let mut met = false;
            // What this handle knows the name to hold needs nothing done:
            // its own writing or one it read, of this version or a later
            // one, over which a write would be taken whatever its version.
            if !known.look && known.holds(asked) {
                COUNTED.skipped.fetch_add(1, Relaxed);
                return Ok(());
            }
            if known.look {
                let read = match within(left(answer, until), self.read(key, asked.version.read)).await {
                    Ok(read) => read,
                    Err(err) => {
                        known.last = Some(Moment::now());
                        return Err(err);
                    }
                };
                match read {
                    None => (known.there, known.rank) = (None, None),
                    Some(seen) => {
                        // Whose it is, where the writing and whoever asks both say: this table's, or one's that was at this place before it.
                        let this_tables = seen.table.zip(asked.version.table).map(|(theirs, ours)| theirs == ours);
                        // A writing of this handle's that was not answered in time, landed after all: its own.
                        if known.adrift.is_some() && known.adrift == seen.rank && this_tables != Some(false) {
                            known.mine = Some(seen.version.clone());
                        }
                        if known.adrift.is_some_and(|adrift| seen.rank.is_some_and(|holds| holds >= adrift)) {
                            known.adrift = None;
                        }
                        let own = known.mine.as_ref().is_some_and(|mine| same(mine, &seen.version));
                        met = known.mine.is_some() && !own;
                        (known.there, known.rank) = (Some(seen.version), seen.rank);
                        let as_new = match known.rank {
                            // Another table's, left here: written over, whatever version it is of.
                            _ if this_tables == Some(false) => false,
                            Some(holds) if holds == asked.version.of => true,
                            // A later version of this table.
                            Some(holds) if holds > asked.version.of && this_tables == Some(true) => true,
                            // A later version, and whose is not said: if the table has it. Else it was left by a table that is gone.
                            Some(holds) if holds > asked.version.of => {
                                COUNTED.asked_of_the_table.fetch_add(1, Relaxed);
                                let has = (asked.version.has)(store.clone(), holds);
                                let has = match left(answer, until) {
                                    Some(answer) => tokio::time::timeout(answer, has).await.unwrap_or_else(|_| Err(anyhow::anyhow!("no answer within {answer:?}"))),
                                    None => has.await,
                                };
                                match has {
                                    Ok(has) => has,
                                    Err(err) => {
                                        known.last = Some(Moment::now());
                                        return Err(object_store::Error::Generic { store: "rewrite", source: format!("whether the table has version {holds}: {err:#}").into() });
                                    }
                                }
                            }
                            _ => false,
                        };
                        if as_new {
                            COUNTED.skipped.fetch_add(1, Relaxed);
                            known.look = !own;
                            return Ok(());
                        }
                    }
                }
            }
            let mode = match &known.there {
                Some(there) => PutMode::Update(there.clone()),
                None => PutMode::Create,
            };
            COUNTED.puts.fetch_add(1, Relaxed);
            match within(left(answer, until), self.by.put_opts(key, PutPayload::from(asked.body.clone()), put_options(mode, &asked.version, asked.nothing))).await {
                Ok(put) => {
                    let version = UpdateVersion::from(put);
                    // A store that says nothing of what it wrote: the name is read before the next.
                    let said = version.version.is_some() || version.e_tag.is_some();
                    (known.last, known.look) = (Some(Moment::now()), met || !said);
                    (known.there, known.mine, known.rank) = (Some(version.clone()), Some(version), Some(asked.version.of));
                    known.adrift = None;
                    return Ok(());
                }
                Err(err) if anothers(&err) => {
                    COUNTED.refused_for_anothers.fetch_add(1, Relaxed);
                    known.look = true;
                    refused = Some(err);
                }
                Err(err) => {
                    if too_many(&err) {
                        COUNTED.refused_for_too_many.fetch_add(1, Relaxed);
                    }
                    if unanswered(&err) {
                        known.adrift = Some(asked.version.of);
                    }
                    (known.last, known.look) = (Some(Moment::now()), true);
                    return Err(err);
                }
            }
        }
        known.last = Some(Moment::now());
        Err(refused.expect("a write refused twice"))
    }

    /// `asked` is what `key` is to hold, sent by a task when the name's
    /// time has come. `tried`: a send of it has failed. The newest stays:
    /// one asked now takes the place of what waits unless that is of a
    /// later version, and one that failed gives way to any of its version
    /// or a later one asked since.
    fn put_off(self: &Arc<Self>, store: &Store, key: &StorePath, asked: Asked, tried: bool) {
        COUNTED.put_off.fetch_add(1, Relaxed);
        let gate = {
            let mut names = self.names.lock().expect("the names written again");
            let name = names.entry(key.clone()).or_default();
            let stays = name.waiting.as_ref().is_some_and(|waiting| match tried {
                false => waiting.asked.version.of > asked.version.of,
                true => waiting.asked.version.of >= asked.version.of,
            });
            if !stays {
                name.waiting = Some(Owed { asked, tried });
            }
            if std::mem::replace(&mut name.writer, true) {
                return;
            }
            name.gate.clone()
        };
        // The names are let go of before the task is made. A runtime that
        // is ending drops a task where it is made, on this thread, and the
        // task's going says so under the names: with them held here, this
        // thread would wait for itself.
        REWRITES_WAITING.fetch_add(1, Relaxed);
        self.tasks.fetch_add(1, Relaxed);
        let store = store.clone();
        let mut writer = Writer { of: self.clone(), key: key.clone(), there: true };
        tokio::spawn(async move {
            loop {
                // One write of the name at a time, and this one no sooner
                // after the last than the store takes them.
                let mut known = gate.lock().await;
                let wait = known.last.map_or(Duration::ZERO, |at| REWRITES_APART.saturating_sub(at.elapsed()));
                let (done, owed) = {
                    let mut names = writer.of.names.lock().expect("the names written again");
                    let name = names.get_mut(&writer.key).expect("a name with a writer");
                    match name.waiting.is_none() {
                        // Nothing waits: done, with no time of the name's to wait out.
                        true => {
                            name.writer = false;
                            (true, None)
                        }
                        false if wait.is_zero() => {
                            let owed = name.waiting.take();
                            name.in_hand = owed.as_ref().map(|owed| owed.asked.version.of);
                            (false, owed)
                        }
                        false => (false, None),
                    }
                };
                if done {
                    writer.done();
                    break;
                }
                let Some(owed) = owed else {
                    drop(known);
                    tokio::time::sleep(wait).await;
                    continue;
                };
                // The name's time: it has taken no write for as long as one is
                // owed. One that was sent and not taken is given up then,
                // and the name said to be behind: a later commit's is sent
                // in its turn, and is not said to be behind before it has
                // been tried, which after a quiet time the store may take.
                let over = known.failing.as_ref().is_some_and(|failing| failing.since.elapsed() >= REWRITE_OWED_FOR);
                if over && owed.tried {
                    known.behind(&writer.key, owed.asked.version.of);
                    writer.of.names.lock().expect("the names written again").get_mut(&writer.key).expect("a name with a writer").in_hand = None;
                    continue;
                }
                if owed.tried {
                    COUNTED.sent_again.fetch_add(1, Relaxed);
                }
                // No longer than the name's time lasts, and for one answer's time at the least.
                let until = known.failing.as_ref().map_or(Moment::now() + REWRITE_OWED_FOR, |failing| failing.since + REWRITE_OWED_FOR).max(Moment::now() + REWRITE_ANSWER);
                let sent = writer.of.send(&store, &writer.key, &owed.asked, &mut known, Some(REWRITE_ANSWER), Some(until)).await;
                if sent.is_err() {
                    known.behind(&writer.key, owed.asked.version.of);
                }
                let mut names = writer.of.names.lock().expect("the names written again");
                let name = names.get_mut(&writer.key).expect("a name with a writer");
                name.in_hand = None;
                if sent.is_err() {
                    // Owed still, unless one as new was asked meanwhile.
                    if name.waiting.as_ref().is_none_or(|waiting| waiting.asked.version.of < owed.asked.version.of) {
                        name.waiting = Some(Owed { asked: owed.asked, tried: true });
                    }
                }
            }
        });
    }
}

/// How many writes [`Store::rewrite`] has put off in this process.
pub fn rewrites_put_off() -> u64 {
    COUNTED.put_off.load(Relaxed)
}

/// What became of the writes [`Store::rewrite`] was asked for in this
/// process, where they are not written as any object is.
pub fn rewrites_counted() -> RewriteCounts {
    RewriteCounts {
        put_off: COUNTED.put_off.load(Relaxed),
        puts: COUNTED.puts.load(Relaxed),
        heads: COUNTED.heads.load(Relaxed),
        gets: COUNTED.gets.load(Relaxed),
        get_bytes: COUNTED.get_bytes.load(Relaxed),
        asked_of_the_table: COUNTED.asked_of_the_table.load(Relaxed),
        refused_for_anothers: COUNTED.refused_for_anothers.load(Relaxed),
        refused_for_too_many: COUNTED.refused_for_too_many.load(Relaxed),
        skipped: COUNTED.skipped.load(Relaxed),
        sent_again: COUNTED.sent_again.load(Relaxed),
        late: COUNTED.late.load(Relaxed),
        given_up: COUNTED.given_up.load(Relaxed),
        left: COUNTED.left.load(Relaxed),
    }
}

/// How long a process about to end waits for the writes put off.
const REWRITES_SETTLE: Duration = Duration::from_secs(if cfg!(test) { 2 } else { 10 });

/// Wait for the writes [`Store::rewrite`] has put off, ten seconds at the
/// most: for a process that has committed and is about to end, which would
/// else leave such a name saying the version before its last. Every
/// handle's: a server that closes one table of many waits for that table's
/// alone ([`Store::rewrites_settled`]). A name still to be written when the
/// wait runs out is said and counted.
pub async fn rewrites_settled() {
    if !settled(&REWRITES_WAITING).await {
        let handles: Vec<Arc<Rewrites>> = HANDLES.lock().expect("the handles that write names again").iter().filter_map(std::sync::Weak::upgrade).collect();
        for handle in handles {
            handle.say_left(REWRITES_SETTLE);
        }
    }
}

/// For a test of what is made of these counts: each of the seven a server
/// says, raised by an amount of its own.
#[cfg(test)]
pub(crate) fn count_more(more: [u64; 7]) {
    let counts = [&COUNTED.put_off, &COUNTED.sent_again, &COUNTED.refused_for_anothers, &COUNTED.refused_for_too_many, &COUNTED.late, &COUNTED.given_up, &COUNTED.left];
    for (count, more) in counts.into_iter().zip(more) {
        count.fetch_add(more, Relaxed);
    }
}

/// For tests: how many waits for the writes put off found some to wait
/// for, and how many ran out with some still to be sent.
#[cfg(test)]
pub(crate) static WAITS: (AtomicU64, AtomicU64) = (AtomicU64::new(0), AtomicU64::new(0));

/// Until no task counted in `tasks` is left, ten seconds at the most:
/// whether none is.
async fn settled(tasks: &AtomicU64) -> bool {
    #[cfg(test)]
    if tasks.load(Relaxed) > 0 {
        WAITS.0.fetch_add(1, Relaxed);
    }
    let until = Moment::now() + REWRITES_SETTLE;
    while tasks.load(Relaxed) > 0 && Moment::now() < until {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    #[cfg(test)]
    if tasks.load(Relaxed) > 0 {
        WAITS.1.fetch_add(1, Relaxed);
    }
    tasks.load(Relaxed) == 0
}

/// How long a program that is about to end waits for the uploads that
/// tasks of their own are ending or giving up.
const UPLOADS_SETTLE: Duration = Duration::from_secs(20);

/// Wait for the uploads that tasks of their own are ending or giving up
/// ([`Upload::settled`]), [`UPLOADS_SETTLE`] at the most: for a process
/// that is about to end. Its runtime takes those tasks with it, and what
/// they had not ended or given up stays in the store as parts. One still
/// under way when the wait runs out is said. Every table's: a server that
/// closes one table of many waits for that table's alone
/// ([`Store::uploads_settled`]).
pub async fn uploads_settled() {
    if !Upload::settled(UPLOADS_SETTLE).await {
        eprintln!("uploads that were being ended or given up are left to the store: they had not ended after {} s", UPLOADS_SETTLE.as_secs());
    }
}

/// Tables, each by its location, that are kept in a catalog a test made and
/// not in one the environment names: for the tests of a whole server.
#[cfg(test)]
pub(crate) static KEPT_IN: Mutex<Vec<(String, Arc<crate::catalog::Catalog>, crate::catalog::TableName)>> = Mutex::new(Vec::new());

impl Store {
    /// Wait for this table's uploads that tasks of their own are ending or
    /// giving up ([`Upload::settled_of`]), [`UPLOADS_SETTLE`] at the most:
    /// for a table that is closed, in a process that may well go on. What
    /// other tables are sending is not waited for, whoever waits for it
    /// or nobody: a store that answers no giving up of one table's would
    /// else hold the close of every other. A table with no such upload
    /// waits for nothing. What there is to say where some had not ended:
    /// they go on with the process, and it is a process's end that leaves
    /// them to the store.
    pub(crate) async fn uploads_settled(&self) -> Option<String> {
        match Upload::settled_of(self, UPLOADS_SETTLE).await {
            0 => None,
            left => Some(format!(
                "{left} uploads of the table at {} were still being ended or given up {} s after it was closed, and go on by themselves: what is left of them when the program ends stays in the store as parts, until a rule of the bucket clears them",
                self.url,
                UPLOADS_SETTLE.as_secs()
            )),
        }
    }
}

/// `work`, and then [`rewrites_settled`] and [`uploads_settled`], whether
/// `work` failed or not: a command that merges several groups of commits
/// at once lets go of the others at the first that fails, and what those
/// were sending is given up by tasks that are only then begun.
pub async fn settling<T>(work: impl std::future::Future<Output = T>) -> T {
    let done = work.await;
    rewrites_settled().await;
    uploads_settled().await;
    done
}

/// `work` on a runtime of this thread's, and then [`rewrites_settled`]:
/// for a program that does one thing to a table and ends. A write that
/// [`Store::rewrite`] has put off is sent by a task of the runtime, and a
/// runtime let go with its work done takes the task with it, unsent.
pub fn one_shot<T>(work: impl std::future::Future<Output = T>) -> std::io::Result<T> {
    Ok(one_shot_on(&tokio::runtime::Builder::new_current_thread().enable_all().build()?, work))
}

fn one_shot_on<T>(runtime: &tokio::runtime::Runtime, work: impl std::future::Future<Output = T>) -> T {
    runtime.block_on(settling(work))
}

/// Whether the store refused a request for there being too many.
fn too_many(err: &object_store::Error) -> bool {
    let mut said = err.to_string();
    let mut source = std::error::Error::source(err);
    while let Some(under) = source {
        said.push_str(&under.to_string());
        source = under.source();
    }
    said.contains("429 Too Many Requests")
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

/// The same for Google Cloud Storage: the token the first client built
/// fetches, from the machine's metadata server or by the key file the
/// environment names, is the one every client built after it sends, and
/// it is fetched again by whichever of them first finds it near its end.
static GOOGLE_CREDENTIALS: std::sync::Mutex<Option<object_store::gcp::GcpCredentialProvider>> = std::sync::Mutex::new(None);

impl Store {
    pub fn open(spec: &SinkSpec, region: &str) -> Result<Option<Store>> {
        Store::open_with(spec, region, &StoreOptions::default())
    }

    /// `region` is S3's: Google Cloud Storage finds a bucket by its name
    /// alone, and a local directory has none.
    pub fn open_with(spec: &SinkSpec, region: &str, options: &StoreOptions) -> Result<Option<Store>> {
        #[cfg(test)]
        if let SinkSpec::Local(dir) = spec {
            if let Ok(under) = dir.strip_prefix(MEMORY_FOR_TESTS) {
                return Ok(Some(Store::in_memory_for_tests(&under.to_string_lossy())));
            }
        }
        // What both cloud stores' clients are built with.
        let client = || {
            let client = ClientOptions::new()
                .with_timeout(Duration::from_secs(120))
                .with_connect_timeout(Duration::from_secs(5))
                .with_pool_max_idle_per_host(options.idle_connections);
            match options.addresses_kept {
                Some(kept) => client.with_dns_resolver(Arc::new(KeptAddresses::new(kept))),
                None => client,
            }
        };
        let retry = || RetryConfig { max_retries: options.retries, retry_timeout: Duration::from_secs(120), ..Default::default() };
        match spec {
            SinkSpec::Null => Ok(None),
            SinkSpec::Local(dir) => {
                std::fs::create_dir_all(dir).with_context(|| format!("create {}", dir.display()))?;
                let dir = dir.canonicalize()?;
                let store = LocalFileSystem::new_with_prefix(&dir)?;
                Store { store: crate::faults::wrap(Arc::new(store))?, prefix: String::new(), url: format!("file://{}", dir.display()), pointer: None, again: None }.cataloged().map(Some)
            }
            SinkSpec::S3 { bucket, prefix } => {
                let mut builder = AmazonS3Builder::from_env().with_bucket_name(bucket).with_region(region).with_retry(retry()).with_client_options(client());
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
                Store { store: crate::faults::wrap(Arc::new(store))?, prefix: prefix.clone(), url: format!("s3://{bucket}/{prefix}"), pointer: None, again: None }.cataloged().map(Some)
            }
            SinkSpec::Gcs { bucket, prefix } => {
                // Whose requests these are is for the environment to say, in
                // the order the client's builder looks: a service account's
                // key file named by GOOGLE_SERVICE_ACCOUNT, the file
                // GOOGLE_APPLICATION_CREDENTIALS names or gcloud's own under
                // the home directory, and with none of those the identity
                // of the machine or pod, asked of its metadata server.
                let build = |retry: RetryConfig, credentials: Option<object_store::gcp::GcpCredentialProvider>| {
                    let mut builder = GoogleCloudStorageBuilder::from_env().with_bucket_name(bucket).with_retry(retry).with_client_options(google_client(client()));
                    if let Some(io) = &options.io {
                        builder = builder.with_http_connector(SpawnedReqwestConnector::new(io.clone()));
                    }
                    if let Some(credentials) = credentials {
                        builder = builder.with_credentials(credentials);
                    }
                    builder.build().context("build Google Cloud Storage client")
                };
                let mut credentials = GOOGLE_CREDENTIALS.lock().expect("the stores' credentials");
                let store = build(retry(), credentials.clone())?;
                let shared = credentials.get_or_insert_with(|| store.credentials().clone()).clone();
                drop(credentials);
                let store = crate::faults::wrap(Arc::new(store))?;
                // For the names every commit writes again: see [`Rewrites`].
                // SIGLAKE_GCS_REWRITES=wait: waited for as any object's write is, for measuring the one way beside the other.
                let again = match std::env::var("SIGLAKE_GCS_REWRITES").as_deref() {
                    Ok("wait") => Rewrites::waited_for(store.clone()),
                    _ => Rewrites::new(crate::faults::wrap(Arc::new(build(RetryConfig { max_retries: 0, ..retry() }, Some(shared))?))?),
                };
                Store { store, prefix: prefix.clone(), url: format!("gs://{bucket}/{prefix}"), pointer: None, again: Some(again.shared()) }.cataloged().map(Some)
            }
        }
    }

    /// The same store with the table's place in the catalog the environment
    /// names, when it names one (`SIGLAKE_CATALOG`, see [`crate::catalog`]).
    fn cataloged(self) -> Result<Store> {
        #[cfg(test)]
        if let Some((_, catalog, table)) = KEPT_IN.lock().expect("the tables of the tests").iter().find(|(url, ..)| *url == self.url) {
            return Ok(self.in_catalog(catalog.clone(), table.clone()));
        }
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

    /// Wait for the writes of this handle that [`Store::rewrite`] has put
    /// off, ten seconds at the most: for a table that is closed while the
    /// process goes on. Other tables' writes are not waited for: in a
    /// server of many tables one of them may be owed a write for a minute,
    /// and every table closed meanwhile would wait ten seconds for it.
    pub async fn rewrites_settled(&self) {
        if let Some(again) = &self.again {
            if !settled(&again.tasks).await {
                again.say_left(REWRITES_SETTLE);
            }
        }
    }

    /// Write an object whose name every commit writes again and whose
    /// newest writing nothing waits for: the version hint, and the newest
    /// file list under its fixed name. `version` says which version of the
    /// table the writing is of. In S3 and in a directory it is written as
    /// any object is, and `version` is not looked at. In Google Cloud
    /// Storage it is sent once, on the condition that the name holds what
    /// this handle last saw there, if no write of the name is on its way,
    /// the last was long enough ago and no other was met writing the name;
    /// else it is put off and not waited for, as one is that the store
    /// does not take or does not answer within half a second: see
    /// [`Rewrites`]. That the store refused it for there being too many,
    /// or for another's write, is no failure; any other is told, though
    /// the write is put off all the same.
    pub async fn rewrite(&self, key: &StorePath, body: Bytes, version: Version) -> object_store::Result<()> {
        match &self.again {
            None => self.store.put(key, PutPayload::from(body)).await.map(|_| ()),
            Some(again) => again.ask(self, key, Asked { body, version, nothing: false }).await,
        }
    }

    /// What this handle knows of `key`, a name every commit writes again,
    /// is not to be gone by: whoever holds the handle has read the name and
    /// found it other than as the handle last wrote it, taken away or
    /// written over on no condition. The next write of it asks first what
    /// is there, and is sent where the handle's own word, that it wrote
    /// this version, would have had nothing sent. It waits for nothing: a
    /// go at the name that is under way is not waited for, and the next
    /// one looks.
    pub async fn look_again(&self, key: &StorePath) {
        if let Some(again) = &self.again {
            again.names.lock().expect("the names written again").entry(key.clone()).or_default().look = true;
        }
    }

    /// The newest version of the table that a write of `key` by this
    /// handle, put off, is still to be sent for or is being sent for now,
    /// with a task there to send it: what the name is to hold when this
    /// handle's own writes have gone. `None` where nothing of this
    /// handle's is on its way to the name.
    pub fn rewrite_on_its_way(&self, key: &StorePath) -> Option<u64> {
        let names = self.again.as_ref()?.names.lock().expect("the names written again");
        let name = names.get(key).filter(|name| name.writer)?;
        name.waiting.as_ref().map(|owed| owed.asked.version.of).max(name.in_hand)
    }

    /// `version` of the table has no object under a name that every commit
    /// writes again: the newest file list under its fixed name, where the
    /// table has come to hold more files than a list is written for. In S3
    /// and in a directory the name is deleted, as any is. In Google Cloud
    /// Storage it is written, as [`Store::rewrite`] writes it and on the
    /// same condition, with no bytes and the word on the object that it
    /// holds nothing: the store takes a name away on no condition, so a
    /// delete could take a later version's writing with it, and a name
    /// that is not there says nothing of the version it is not there as
    /// of, for an earlier version's writing to be kept from it by. A
    /// reader takes a writing of no bytes as it takes a name that is not
    /// there ([`crate::iceberg::no_list`]).
    pub async fn unwrite(&self, key: &StorePath, version: Version) -> object_store::Result<()> {
        match &self.again {
            None => self.store.delete(key).await,
            Some(again) => again.ask(self, key, Asked { body: Bytes::new(), version, nothing: true }).await,
        }
    }
}

impl Rewrites {
    /// [`Store::rewrite`] and [`Store::unwrite`], for the store that takes
    /// a write of a name only so often.
    async fn ask(self: &Arc<Self>, store: &Store, key: &StorePath, asked: Asked) -> object_store::Result<()> {
        let again = self;
        let (gate, look) = {
            let mut names = again.names.lock().expect("the names written again");
            let name = names.entry(key.clone()).or_default();
            (name.gate.clone(), name.look)
        };
        if again.waits {
            // Waited for, on the same condition: the client sends again
            // what is refused for there being too many, and what another's
            // write came before is sent again here.
            let mut known = gate.lock().await;
            let mut went = again.send(store, key, &asked, &mut known, None, None).await;
            for _ in 1..REWRITE_WAITED_GOES {
                if !went.as_ref().is_err_and(anothers) {
                    break;
                }
                COUNTED.sent_again.fetch_add(1, Relaxed);
                went = again.send(store, key, &asked, &mut known, None, None).await;
            }
            if went.is_err() {
                COUNTED.given_up.fetch_add(1, Relaxed);
            }
            return went;
        }
        let free = gate.try_lock().ok().filter(|known| !look && !known.look && known.last.is_none_or(|at| at.elapsed() >= REWRITES_APART));
        let Some(mut known) = free else {
            again.put_off(store, key, asked, false);
            return Ok(());
        };
        // What waited and is no newer goes with this one. Where a newer
        // one waits, that is what the name is to hold, and this is not
        // sent before it: the newer is its task's to send, and a task is
        // made for it where it has none, the runtime of its own having
        // ended under it. That is looked for first, before this handle's
        // word that the name holds what is asked: the one that waits is
        // newer than that too.
        let newer_waits = match again.names.lock().expect("the names written again").get_mut(key) {
            Some(name) if name.waiting.as_ref().is_some_and(|waiting| waiting.asked.version.of > asked.version.of) => true,
            Some(name) => {
                name.waiting = None;
                false
            }
            None => false,
        };
        if newer_waits {
            drop(known);
            again.put_off(store, key, asked, false);
            return Ok(());
        }
        // This handle's own last writing is of this version or a later one: done with, unsent.
        if known.holds(&asked) {
            COUNTED.skipped.fetch_add(1, Relaxed);
            return Ok(());
        }
        let mode = match &known.there {
            Some(there) => PutMode::Update(there.clone()),
            None => PutMode::Create,
        };
        COUNTED.puts.fetch_add(1, Relaxed);
        let sent = tokio::time::timeout(REWRITE_AT_ONCE, again.by.put_opts(key, PutPayload::from(asked.body.clone()), put_options(mode, &asked.version, asked.nothing))).await;
        let failed = match sent {
            Ok(Ok(put)) => {
                let version = UpdateVersion::from(put);
                let said = version.version.is_some() || version.e_tag.is_some();
                (known.last, known.look) = (Some(Moment::now()), !said);
                (known.there, known.mine, known.rank) = (Some(version.clone()), Some(version), Some(asked.version.of));
                (known.failing, known.adrift) = (None, None);
                return Ok(());
            }
            // Not answered in time: the request may land yet, and the task finds out.
            Err(_) => None,
            Ok(Err(err)) => Some(err),
        };
        known.look = true;
        // Another's write is no write of this handle's, and the name's time is not put back by it.
        let tried = match &failed {
            Some(err) if anothers(err) => {
                COUNTED.refused_for_anothers.fetch_add(1, Relaxed);
                false
            }
            Some(err) => {
                if too_many(err) {
                    COUNTED.refused_for_too_many.fetch_add(1, Relaxed);
                }
                known.last = Some(Moment::now());
                known.failed(err.to_string());
                true
            }
            None => {
                COUNTED.late.fetch_add(1, Relaxed);
                (known.last, known.adrift) = (Some(Moment::now()), Some(asked.version.of));
                known.failed(format!("no answer within {REWRITE_AT_ONCE:?}"));
                true
            }
        };
        drop(known);
        again.put_off(store, key, asked, tried);
        match failed {
            Some(err) if !anothers(&err) && !too_many(&err) => Err(err),
            _ => Ok(()),
        }
    }
}

/// For tests of what opens its own store from a location: a directory under
/// this one is no directory but a place in one in-memory store of the test
/// process, where the names every commit writes again are written as in
/// Google Cloud Storage. Under a name that begins `slow-`, the store takes
/// 300 ms to say what such a name holds; under one that begins `never-`,
/// it takes no write of such a name; and under one that begins `held-` it
/// does not say what such a name holds before a wait for the writes put
/// off has begun, so that a write put off has certainly not gone when
/// whoever put it off comes to wait for it, and goes as soon as it does.
#[cfg(test)]
pub(crate) const MEMORY_FOR_TESTS: &str = "/siglake-memory-for-tests";

#[cfg(test)]
impl Store {
    fn in_memory_for_tests(under: &str) -> Store {
        static OVER: std::sync::OnceLock<Arc<dyn ObjectStore>> = std::sync::OnceLock::new();
        let over = OVER.get_or_init(|| Arc::new(object_store::memory::InMemory::new())).clone();
        let under = under.trim_matches('/').to_string();
        let by = tests::told(&over);
        if under.starts_with("slow-") {
            by.get_ms.store(300, Relaxed);
        }
        if under.starts_with("never-") {
            by.never.store(true, Relaxed);
        }
        if under.starts_with("held-") {
            by.held_from.store(WAITS.0.load(Relaxed), Relaxed);
        }
        Store { store: over, url: format!("memory:///{under}"), prefix: under, pointer: None, again: Some(Rewrites::new(by).shared()) }
    }
}

/// The tests of names put off share one count of them, and go one at a
/// time, in whichever module they are. Those of this module each run on a
/// clock held still (`start_paused`), which moves to the next time anything
/// waits for when nothing else can run: what they say of times is so on a
/// machine however busy.
#[cfg(test)]
pub(crate) fn one_at_a_time() -> &'static tokio::sync::Mutex<()> {
    static ONE: std::sync::OnceLock<tokio::sync::Mutex<()>> = std::sync::OnceLock::new();
    ONE.get_or_init(|| tokio::sync::Mutex::new(()))
}

#[cfg(test)]
impl Store {
    /// A table at the root of `over` whose names every commit writes again
    /// are written as Google Cloud Storage's are: for tests, with a store
    /// that keeps to a write's condition as that one does. A handle as a
    /// program of its own would have it: what it knows of a name no other
    /// handle knows.
    pub(crate) fn putting_off(over: Arc<dyn ObjectStore>) -> Store {
        Store { store: over.clone(), prefix: String::new(), url: "memory:///table".to_string(), pointer: None, again: Some(Rewrites::new(over).shared()) }
    }
}

/// The client's options for Google Cloud Storage. Its requests are made
/// with HTTP/1.1, a connection a request at a time, as S3's are and as the
/// client does unless told otherwise. Google's endpoint also speaks HTTP/2,
/// where the requests to one address share a connection, and
/// `SIGLAKE_GCS_HTTP=2` lets the client use it: for measuring the one
/// against the other, and not a setting the documentation offers.
fn google_client(client: ClientOptions) -> ClientOptions {
    match std::env::var("SIGLAKE_GCS_HTTP").as_deref().map(str::trim) {
        Ok("2") => client.with_allow_http2(),
        _ => client,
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
    /// A permit a MiB of the files on their way to the store, and how many
    /// there are.
    under_way: Arc<Semaphore>,
    most_under_way: u32,
    /// How many of those may be taken before a table whose files the store
    /// refuses is told no more ([`Refused::no_more`]); none where it never
    /// is.
    refused: Option<u32>,
    /// The count of all that the server holds, once it is made.
    room: crate::merger::Room,
}

impl Waiting {
    /// MiB of the log that may be behind what waits where nobody said and
    /// there is no disk of the log to go by.
    pub const MIB: usize = 64 << 10;

    pub fn new(log_mib: usize, keep_bytes: u64, under_way_mib: usize) -> Arc<Waiting> {
        let [most, most_under_way] = [log_mib, under_way_mib].map(|mib| mib.clamp(1, u32::MAX as usize >> 4) as u32);
        Arc::new(Waiting { log: Arc::new(Semaphore::new(most as usize)), most, keep_bytes, under_way: Arc::new(Semaphore::new(most_under_way as usize)), most_under_way, refused: Some(most_under_way / 4), room: Default::default() })
    }

    /// The same, with `mib` of files on their way as what a table whose
    /// files the store refuses is told no more at: a quarter of the room
    /// for them where nobody said, and never at 0.
    pub fn refusing_at(self: Arc<Waiting>, mib: Option<usize>) -> Arc<Waiting> {
        let mut waiting = Arc::into_inner(self).expect("nobody else has it yet");
        if let Some(mib) = mib {
            waiting.refused = (mib > 0).then(|| mib.min(waiting.most_under_way as usize) as u32);
        }
        Arc::new(waiting)
    }

    /// Files are kept for their merges where `held` has room for them, from
    /// now on.
    pub(crate) fn held_to(&self, held: &Arc<crate::held::Held>) {
        let _ = self.room.set(Arc::downgrade(held));
    }

    /// So many MiB of files on their way, for as long as what this gives is
    /// kept: for a test.
    #[cfg(test)]
    pub(crate) fn on_their_way_for_tests(&self, mib: u32) -> OwnedSemaphorePermit {
        self.under_way.clone().try_acquire_many_owned(mib).expect("the room")
    }

    /// The MiB of the files on their way to the store now, of every table.
    pub(crate) fn on_their_way(&self) -> u32 {
        self.most_under_way - (self.under_way.available_permits() as u32).min(self.most_under_way)
    }

    /// Room for a file of `bytes` on its way to the store. They are bounded
    /// by their number too ([`UploadOptions::max_in_flight`]), but one of rows
    /// that say nine megabytes each is 175 MiB, and as many of those as that
    /// lets be under way are more than a small server has. A file larger than
    /// all the room goes when nothing else does.
    async fn way(&self, permits: u32) -> OwnedSemaphorePermit {
        self.under_way.clone().acquire_many_owned(permits).await.expect("the room is there for as long as the server runs")
    }

    /// The permits for a file of `bytes` ([`Waiting::way`]).
    fn permits(&self, bytes: usize) -> u32 {
        bytes.div_ceil(1 << 20).clamp(1, self.most_under_way as usize) as u32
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
    /// `waits` is called where there is no place at once.
    fn place(&self, logged: u64, rt: &Handle, metrics: &Arc<Metrics>, waits: &mut dyn FnMut()) -> Place {
        let permits = logged.div_ceil(1 << 20).clamp(1, u64::from(self.most)) as u32;
        let wait = Instant::now();
        let permit = rt.block_on(or_waits(self.log.clone().acquire_many_owned(permits), waits)).expect("the places are there for as long as the server runs");
        metrics.uncommitted_wait_ns.fetch_add(wait.elapsed().as_nanos() as u64, Relaxed);
        metrics.uncommitted_batches.fetch_add(1, Relaxed);
        metrics.uncommitted_log_bytes.fetch_add(logged, Relaxed);
        Place { metrics: metrics.clone(), logged, _permit: permit }
    }

    /// Count `bytes` of a file that waits for its commit as kept in
    /// memory, unless that would be more than may be, or the server holds as
    /// much as it may of all: the file then waits without them, and its merge
    /// reads them from the store.
    fn keeps(&self, bytes: u64, metrics: &Arc<Metrics>) -> Option<KeptWaiting> {
        if !crate::merger::is_room(&self.room) {
            return None;
        }
        if metrics.uncommitted_kept_bytes.fetch_add(bytes, Relaxed) + bytes > self.keep_bytes {
            metrics.uncommitted_kept_bytes.fetch_sub(bytes, Relaxed);
            return None;
        }
        Some(KeptWaiting { metrics: metrics.clone(), bytes })
    }
}

/// What `comes` to, with `waits` called where that is not there at once.
async fn or_waits<T>(comes: impl std::future::Future<Output = T>, waits: &mut dyn FnMut()) -> T {
    tokio::pin!(comes);
    tokio::select! {
        biased;
        it = &mut comes => return it,
        _ = std::future::ready(()) => waits(),
    }
    comes.await
}

/// How long a store has taken none of a table's files, while it refuses
/// those it is sent, before the table is one whose files it refuses: a
/// store that has too much for a moment refuses some and takes others.
const REFUSED_AFTER: Duration = if cfg!(test) { Duration::from_millis(300) } else { Duration::from_secs(5) };
/// And how long where it says nothing at all: a long file takes a while,
/// and one of several more. Less where a worker of the table waits for one
/// of them to be taken: it has as many on their way as may be, and the
/// store has had all of them for as long.
const UNANSWERED_AFTER: Duration = Duration::from_secs(30);
const WAITED_FOR_AFTER: Duration = if cfg!(test) { Duration::from_millis(600) } else { Duration::from_secs(10) };

/// Whether the store takes one table's files, for the server's other tables
/// to be told apart from it.
///
/// A file the store refuses is tried until it is taken, and is in memory
/// meanwhile. So a table whose files are all refused (its place in the store
/// has a policy of its own, or is gone) holds more with every batch, and
/// what it holds of is the server's: the room for files on their way, and
/// once a worker of it waits there, the room for requests, which its queued
/// segments fill. The other tables' requests then waited behind it, though
/// the store took everything of theirs: with two workers and 8 GiB they came
/// to a tenth of their pace after a gibibyte of requests to the table that
/// was refused.
///
/// So such a table is held to a part of the room. Past [`Waiting::refused`]
/// its senders are told to send again ([`Refused::no_more`]), before
/// anything of a request is taken. What it had taken by then is still
/// written into files and waits, all but the last quarter of the room, which
/// its workers leave to the others ([`Uploader::submit`]). They leave it from
/// the first refusal of one of its files, before the table is known to be
/// refused: ten tables of twelve whose store refused them had filled all the
/// room in that time, and the other two had no new row for 55 s.
pub struct Refused {
    /// The table, as the log names it.
    table: String,
    metrics: Arc<Metrics>,
    waiting: Arc<Waiting>,
    /// How many of its files are on their way, and since when the store has
    /// taken none: since the last it took, or since the first of these was
    /// sent.
    since: Mutex<(usize, tokio::time::Instant)>,
    /// Whether the store refuses them.
    is: tokio::sync::watch::Sender<bool>,
    /// Whether they leave the others the last quarter of the room: from the
    /// first that the store refuses until it takes one.
    held_back: tokio::sync::watch::Sender<bool>,
    /// Whether the log says that the table's senders are told no more.
    said: std::sync::atomic::AtomicBool,
}

impl Refused {
    pub(crate) fn new(table: String, metrics: Arc<Metrics>, waiting: Arc<Waiting>) -> Arc<Refused> {
        Arc::new(Refused { table, metrics, waiting, since: Mutex::new((0, tokio::time::Instant::now())), is: tokio::sync::watch::Sender::new(false), held_back: tokio::sync::watch::Sender::new(false), said: Default::default() })
    }

    fn since(&self) -> std::sync::MutexGuard<'_, (usize, tokio::time::Instant)> {
        self.since.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Whether the store refuses the table's files now.
    pub fn is(&self) -> bool {
        *self.is.borrow()
    }

    /// A file of the table is on its way.
    fn sent(&self) {
        let mut since = self.since();
        if since.0 == 0 {
            since.1 = tokio::time::Instant::now();
        }
        since.0 += 1;
    }

    /// The store has taken one.
    fn taken(&self) {
        let mut since = self.since();
        *since = (since.0.saturating_sub(1), tokio::time::Instant::now());
        self.held_back.send_if_modified(std::mem::take);
        if self.is.send_if_modified(std::mem::take) {
            self.metrics.tables_refused_by_store.fetch_sub(1, Relaxed);
            eprintln!(
                "the store takes the files of {} again{}",
                self.table,
                if self.said.swap(false, Relaxed) { ", and the server its requests" } else { "" }
            );
        }
    }

    /// The store has refused one.
    fn failed(&self, why: &anyhow::Error) {
        self.held_back.send_if_modified(|held_back| !std::mem::replace(held_back, true));
        self.not_taken(REFUSED_AFTER, || format!("The last try: {why:#}"));
    }

    /// It has not answered for one.
    fn unanswered(&self) {
        self.not_taken(UNANSWERED_AFTER, || "It has not answered the last try".to_string());
    }

    /// A worker of the table waits for one to be taken.
    fn waited_for(&self) {
        self.not_taken(WAITED_FOR_AFTER, || "It has answered none of them".to_string());
    }

    /// The table is one whose files the store refuses if it has taken none
    /// for `after`.
    fn not_taken(&self, after: Duration, why: impl FnOnce() -> String) {
        let since = self.since();
        let long = since.1.elapsed();
        if since.0 == 0 || long < after {
            return;
        }
        self.held_back.send_if_modified(|held_back| !std::mem::replace(held_back, true));
        if self.is.send_if_modified(|is| !std::mem::replace(is, true)) {
            self.metrics.tables_refused_by_store.fetch_add(1, Relaxed);
            let then = match self.waiting.refused {
                Some(mib) => format!("Past {mib} MiB of files that wait for the store, those of every table together, its requests are answered 429 (--refused-uploads-mb)"),
                None => "Its requests are taken for as long as there is room for them (--refused-uploads-mb 0)".to_string(),
            };
            eprintln!(
                "the store has taken no file of {} for {:.0} s, and {} wait: they are tried until it takes them. {then}. {}",
                self.table,
                long.as_secs_f64(),
                since.0,
                why()
            );
        }
    }

    /// As a store that refuses the table's files leaves it, for a test of what
    /// is made of that: `mib` of files wait, for as long as what this gives
    /// is kept.
    #[cfg(test)]
    pub(crate) fn refused_for_tests(&self, mib: u32) -> OwnedSemaphorePermit {
        self.sent();
        std::thread::sleep(REFUSED_AFTER + Duration::from_millis(1));
        self.failed(&anyhow::anyhow!("403"));
        self.waiting.under_way.clone().try_acquire_many_owned(mib).expect("the room")
    }

    /// As a store that has refused one file of the table leaves it, and no
    /// more yet: for a test.
    #[cfg(test)]
    pub(crate) fn refused_once_for_tests(&self) {
        self.sent();
        self.failed(&anyhow::anyhow!("403"));
    }

    /// And as one that has taken them.
    #[cfg(test)]
    pub(crate) fn taken_for_tests(&self) {
        self.taken();
    }

    /// Whether the table's senders are to be told to send again: the store
    /// refuses its files, and as much waits for the store as may while it
    /// does. Asked of a request only on a server that has such a table.
    pub fn no_more(&self) -> bool {
        let Some(most) = self.waiting.refused else { return false };
        if !self.is() || self.waiting.on_their_way() < most {
            return false;
        }
        if !self.said.swap(true, Relaxed) {
            eprintln!("requests for {} are answered 429: the store takes none of its files, and {} MiB of files wait (--refused-uploads-mb {most})", self.table, self.waiting.on_their_way());
        }
        true
    }

    /// Waits until a file of `permits` MiB of the table may go for the room
    /// there is: at once, but where the store has refused the table's files
    /// ([`Refused::held_back`]) and no more than the last quarter would be
    /// left. That is the other tables'.
    async fn leaves_room(&self, permits: u32) {
        let mut is = self.held_back.subscribe();
        let most = self.waiting.most_under_way - self.waiting.most_under_way / 4;
        while *is.borrow_and_update() && self.waiting.on_their_way() + permits > most && self.since().0 > 0 {
            let _ = tokio::time::timeout(Duration::from_millis(100), is.changed()).await;
        }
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
    refused: Arc<Refused>,
    /// For tests: the files each job's batch was written as, as its
    /// [`BatchTokens`] counted them when the job was handed over.
    #[cfg(test)]
    pub(crate) handed: std::sync::Mutex<Vec<usize>>,
}

#[derive(Debug, Clone)]
pub struct UploadOptions {
    /// Hand each stored file's bytes on with it, for merging.
    pub keep: bool,
    pub index_attach: IndexAttach,
    /// Files being uploaded at once before workers block, or fewer where
    /// they are long ([`Waiting::way`]).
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
        let table = store.as_ref().map_or("a table that is not stored".to_string(), |store| format!("the table at {}", store.url));
        let refused = Refused::new(table, metrics.clone(), waiting.clone());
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
            refused,
            #[cfg(test)]
            handed: std::sync::Mutex::new(Vec::new()),
        }
    }

    /// A place among what waits for its commit, for a batch with `logged`
    /// bytes of the log behind it, before its files are queued. Called
    /// from worker threads; blocks while as much waits as may ([`Waiting`]).
    /// `waits` is called where it is to.
    pub fn place(&self, logged: u64, waits: &mut dyn FnMut()) -> Place {
        self.waiting.place(logged, &self.rt, &self.metrics, waits)
    }

    pub fn store(&self) -> Option<&Store> {
        self.store.as_ref()
    }

    /// Whether the store takes the table's files.
    pub fn refused(&self) -> &Arc<Refused> {
        &self.refused
    }

    /// The room for a file of the table's on its way to the store. Where
    /// the store refuses the table's files its worker may wait here for as
    /// long as that lasts, and `aside` is called as it begins to and as it
    /// ends, for it to be counted out of the server's workers meanwhile.
    async fn room(&self, bytes: usize, aside: &dyn Fn(bool)) -> OwnedSemaphorePermit {
        let permits = self.waiting.permits(bytes);
        let mut is = self.refused.held_back.subscribe();
        loop {
            if *is.borrow_and_update() {
                aside(true);
                self.refused.leaves_room(permits).await;
                aside(false);
            }
            // A table found refused while a file of it waits for its turn
            // at the room gives that turn up: those behind it go on.
            let way = self.waiting.way(permits);
            tokio::pin!(way);
            loop {
                tokio::select! {
                    biased;
                    permit = &mut way => return permit,
                    _ = is.changed() => break,
                    _ = tokio::time::sleep(Duration::from_secs(1)) => self.refused.waited_for(),
                }
            }
        }
    }

    /// A file's place among those the table is sending ([`OnItsWay`]):
    /// waited for, but not of a table whose files the store refuses. A store
    /// that answers nothing leaves the places taken for minutes, and the
    /// file waits for one by itself then, not with its worker.
    async fn place_to_send(&self) -> Option<OwnedSemaphorePermit> {
        let mut is = self.refused.is.subscribe();
        let slot = self.slots.clone().acquire_owned();
        tokio::pin!(slot);
        loop {
            let refused = *is.borrow_and_update();
            tokio::select! {
                biased;
                slot = &mut slot => return Some(slot.expect("upload semaphore closed")),
                _ = std::future::ready(()), if refused => return None,
                _ = is.changed() => {}
                _ = tokio::time::sleep(Duration::from_secs(1)) => self.refused.waited_for(),
            }
        }
    }

    /// Queue a file for upload. Called from worker threads; blocks while the
    /// upload queue is full, and calls `waits` where it is. `aside` is as
    /// [`Uploader::room`] says.
    pub fn submit(&self, job: FileJob, aside: &dyn Fn(bool), waits: &mut dyn FnMut()) {
        #[cfg(test)]
        self.handed.lock().expect("the files handed over").push(job.tokens.files());
        let wait = Instant::now();
        let bytes = job.bytes.len() + job.sidecar.as_ref().map_or(0, |(_, bytes)| bytes.len());
        let (slot, permit) = self.rt.block_on(or_waits(async { (self.place_to_send().await, self.room(bytes, aside).await) }, waits));
        self.metrics.upload_wait_ns.fetch_add(wait.elapsed().as_nanos() as u64, Relaxed);

        let store = self.store.clone();
        let metrics = self.metrics.clone();
        let done = self.done.clone();
        let (threshold, part_bytes, part_concurrency) = (self.multipart_threshold, self.part_bytes, self.part_concurrency);
        let (keep, waiting) = (self.keep, self.waiting.clone());
        let mut to = OnItsWay { slots: self.slots.clone(), slot, refused: self.refused.clone() };
        metrics.uploads_in_flight.fetch_add(1, Relaxed);
        self.refused.sent();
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
                    put_until_stored(store, &store.key(path), bytes, threshold, part_bytes, part_concurrency, &metrics, &mut to).await;
                }
            }
            to.refused.taken();
            metrics.upload_ns.fetch_add(started.elapsed().as_nanos() as u64, Relaxed);
            metrics.files_uploaded.fetch_add(1, Relaxed);
            metrics.rows_uploaded.fetch_add(job.rows, Relaxed);
            metrics.bytes_uploaded.fetch_add(size, Relaxed);
            metrics.uploads_in_flight.fetch_sub(1, Relaxed);
            drop((permit, to));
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

/// An object on its way to the store in parts.
///
/// A store keeps the parts of an upload that is neither ended nor given
/// up, and charges for them, until a rule of the bucket clears them, or
/// for good where there is none. So an upload that will not be ended is
/// given up, however that comes about:
///
/// - a part fails ([`Upload::room`], [`Upload::finish`]): given up, and
///   its sender hears of the failure once it is, or [`SENDER_WAITS`] on.
///   Not so the last part where it is short of a whole one, and the
///   ending itself: the store's client sends that part as it ends the
///   upload, gives the upload up itself when either fails, and has the
///   sender wait for the store's answer to that ([`Upload::finish`]);
/// - its sender gives it up ([`Upload::abort`]);
/// - it is let go of unended, as by a task that is cancelled or a merge
///   that a stopping server ends where it is: a task of its own gives it
///   up, and [`Upload::settled`] waits for those;
/// - its sender is cancelled while it is being ended: the ending goes on
///   by itself, and the object is in the store or the upload given up.
///
/// It is given up once none of its parts is on its way ([`given_up`]): a
/// store keeps a part that reaches it after its upload was given up, and
/// the upload with it.
///
/// How long each waits. The parts on their way: [`PARTS_WITHIN`]. A sender
/// for its upload to be given up, parts and the store's answer together:
/// [`SENDER_WAITS`], after which it has its error and goes on, and the
/// giving up goes on by its own task. That task for the store's answer:
/// what the store's client allows a request, and [`ANSWER_WITHIN`] where
/// no answer comes at all.
///
/// What is left is a process that is killed, or that ends before those
/// tasks have: for that a bucket wants its rule all the same.
pub(crate) struct Upload {
    writer: Option<WriteMultipart>,
    /// Its table's count of the uploads that nothing waits for.
    of: Arc<Unwaited>,
}

/// The uploads that tasks of their own are ending or giving up with
/// nothing waiting for them any more, and what is told when there are
/// none: the whole process's, for a program that is about to end. An
/// upload whose sender still waits for its task is that sender's and none
/// of these: a server of many tables has such uploads at any moment.
static SETTLING: AtomicUsize = AtomicUsize::new(0);
static SETTLED: tokio::sync::Notify = tokio::sync::Notify::const_new();

/// The same of one table's uploads by themselves, for a table that is
/// closed in a process that goes on: another table's uploads are nothing
/// for it to wait for, and nothing for it to speak of. One for a table's
/// location, there for as long as an upload of that table holds it.
struct Unwaited {
    of: String,
    settling: AtomicUsize,
    settled: tokio::sync::Notify,
}

/// Those that uploads hold, by their tables' locations.
static UNWAITED: Mutex<std::collections::BTreeMap<String, std::sync::Weak<Unwaited>>> = Mutex::new(std::collections::BTreeMap::new());

impl Unwaited {
    /// The one the uploads of `store`'s table share.
    fn of(store: &Store) -> Arc<Unwaited> {
        let mut all = UNWAITED.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(held) = all.get(&store.url).and_then(std::sync::Weak::upgrade) {
            return held;
        }
        let of = Arc::new(Unwaited { of: store.url.clone(), settling: AtomicUsize::new(0), settled: tokio::sync::Notify::new() });
        all.insert(store.url.clone(), Arc::downgrade(&of));
        of
    }

    /// The one they hold now, where any of them does.
    fn held(store: &Store) -> Option<Arc<Unwaited>> {
        let all = UNWAITED.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        all.get(&store.url).and_then(std::sync::Weak::upgrade)
    }
}

impl Drop for Unwaited {
    /// Gone with the last upload that held it, unless an upload of the
    /// same table has begun another since.
    fn drop(&mut self) {
        let mut all = UNWAITED.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if all.get(&self.of).is_some_and(|held| held.strong_count() == 0) {
            all.remove(&self.of);
        }
    }
}

/// Where a task that ends an upload or gives it up stands with what began
/// it: waited for, let go of while it goes on, or ended.
const AWAITED: u8 = 0;
const LET_GO: u8 = 1;
const ENDED: u8 = 2;

/// That, and the table whose upload it is.
struct Stands {
    stands: std::sync::atomic::AtomicU8,
    of: Arc<Unwaited>,
}

/// Such a task's own hold of that, for as long as the task goes on.
struct Going(Arc<Stands>);

/// The hold of whatever waits for the task: its sender, or the task that
/// began it. Let go of before the task has ended, as by a sender that is
/// cancelled or has waited long enough, the task is one of [`SETTLING`]
/// and of its table's until it ends.
struct Awaited(Arc<Stands>);

/// The two holds of a task that is about to begin on an upload of `of`'s
/// table.
fn apart(of: &Arc<Unwaited>) -> (Going, Awaited) {
    let stands = Arc::new(Stands { stands: std::sync::atomic::AtomicU8::new(AWAITED), of: of.clone() });
    (Going(stands.clone()), Awaited(stands))
}

fn settled_one(of: &Unwaited) {
    if of.settling.fetch_sub(1, SeqCst) == 1 {
        of.settled.notify_waiters();
    }
    if SETTLING.fetch_sub(1, SeqCst) == 1 {
        SETTLED.notify_waiters();
    }
}

impl Drop for Awaited {
    fn drop(&mut self) {
        if self.0.stands.load(SeqCst) == ENDED {
            return;
        }
        // Counted before it is marked: the task's end, where it comes
        // between the two, takes off what is already there.
        SETTLING.fetch_add(1, SeqCst);
        self.0.of.settling.fetch_add(1, SeqCst);
        if self.0.stands.compare_exchange(AWAITED, LET_GO, SeqCst, SeqCst).is_err() {
            settled_one(&self.0.of);
        }
    }
}

impl Drop for Going {
    fn drop(&mut self) {
        if self.0.stands.swap(ENDED, SeqCst) == LET_GO {
            settled_one(&self.0.of);
        }
    }
}

/// Wait, `within` at the most, until `settling` says none, of which
/// `settled` tells: whether it does.
async fn none_left(settling: &AtomicUsize, settled: &tokio::sync::Notify, within: Duration) -> bool {
    let none = async {
        loop {
            // Listening before the look, so that the last one's end
            // between the look and the wait is not missed.
            let told = settled.notified();
            tokio::pin!(told);
            told.as_mut().enable();
            if settling.load(SeqCst) == 0 {
                return;
            }
            told.await;
        }
    };
    tokio::time::timeout(within, none).await.is_ok()
}

/// Said when a store does not take an upload's cancelling.
fn not_given_up(err: &object_store::Error) {
    eprintln!("an upload that was given up could not be cancelled in the store, which keeps its parts until a rule of the bucket clears them: {err:#}");
}

/// How long the parts of an upload that are on their way are waited for
/// before it is given up. As long as their sender waits
/// ([`SENDER_WAITS`]) in the program, where a sender whose parts never
/// arrive goes on as the giving up is asked for. Under test the parts
/// have 1 s and the sender 2 s, and the tests tell by that which of the
/// two ended a wait: so a giving up answered while its sender still
/// waits, for parts that never arrive, is seen under test and not in
/// the program.
const PARTS_WITHIN: Duration = Duration::from_secs(if cfg!(test) { 1 } else { 10 });

/// How long a sender waits for its upload to be given up: for its parts
/// to arrive and the store to answer, together. A sender that waited for
/// all of it sat through whatever the store's client allows a request (two
/// minutes, and two more of trying again) before it sent a file of rows
/// again or told of a merge that failed, and held the store's one turn
/// meanwhile where the uploads to it take turns ([`Pace`]).
const SENDER_WAITS: Duration = Duration::from_secs(if cfg!(test) { 2 } else { 10 });

/// How long the task that gives an upload up waits for the store's answer.
/// The store's client ends a request by itself well within it, and says
/// why; this is for an answer that never comes at all, so that no task
/// stays, counted, for as long as its process runs.
const ANSWER_WITHIN: Duration = Duration::from_secs(if cfg!(test) { 30 } else { 300 });

/// Wait until no part of the upload is on its way: the first failure among
/// them, if one failed.
async fn arrived(writer: &mut WriteMultipart) -> Option<object_store::Error> {
    let mut failed = None;
    // Each wait ends at the first part that failed, with the rest still on
    // their way.
    while let Err(err) = writer.wait_for_capacity(0).await {
        if failed.is_none() {
            failed = Some(err);
        }
    }
    failed
}

/// Give an upload up in the store, once none of its parts is on its way.
///
/// A store keeps a part that reaches it after its upload was given up, and
/// the upload with it: S3 says so of itself, and that an upload may have
/// to be given up more than once for it. A part that is cut off as it is
/// sent may have reached the store whole, and is stored a moment after the
/// giving up was answered. So the parts on their way are let arrive first,
/// for [`PARTS_WITHIN`] at the most: a store that answers nothing would
/// else hold the giving up, and a server that is stopping with it. What
/// that costs is those parts sent to their end, as many as the upload
/// sends at once. Nothing lists the upload's parts afterwards: one that
/// lands after all this is the bucket's rule's to clear.
async fn given_up(mut writer: WriteMultipart) {
    let _ = tokio::time::timeout(PARTS_WITHIN, arrived(&mut writer)).await;
    match tokio::time::timeout(ANSWER_WITHIN, writer.abort()).await {
        Ok(Ok(())) => {}
        Ok(Err(err)) => not_given_up(&err),
        Err(_) => eprintln!("an upload that was given up got no answer from the store in {} s: the store keeps its parts until a rule of the bucket clears them", ANSWER_WITHIN.as_secs()),
    }
}

/// [`given_up`] by a task of its own, waited for [`SENDER_WAITS`] at the
/// most. Past that, or where what waits is cancelled, the task goes on by
/// itself and is one of those [`Upload::settled`] waits for.
async fn given_up_apart(writer: WriteMultipart, of: &Arc<Unwaited>) {
    let (going, awaited) = apart(of);
    let given = tokio::spawn(async move {
        let _going = going;
        given_up(writer).await;
    });
    let _ = tokio::time::timeout(SENDER_WAITS, given).await;
    drop(awaited);
}

impl Upload {
    /// Begin sending the object `key` in parts of `part_bytes`.
    pub(crate) async fn begin(store: &Store, key: &StorePath, part_bytes: usize) -> Result<Upload> {
        let upload = store.store.put_multipart(key).await?;
        Ok(Upload { writer: Some(WriteMultipart::new_with_chunk_size(upload, part_bytes)), of: Unwaited::of(store) })
    }

    /// Wait until fewer than `uploads` parts are on their way. A part that
    /// has failed is said here, once the upload has been given up or
    /// [`SENDER_WAITS`] have passed.
    pub(crate) async fn room(&mut self, uploads: usize) -> Result<()> {
        let Some(writer) = self.writer.as_mut() else { bail!("the upload was given up") };
        if let Err(err) = writer.wait_for_capacity(uploads).await {
            self.give_up().await;
            return Err(err.into());
        }
        Ok(())
    }

    /// Send `part` once there is room for it ([`Upload::room`]).
    pub(crate) fn put(&mut self, part: Bytes) {
        if let Some(writer) = self.writer.as_mut() {
            writer.put(part);
        }
    }

    /// End the upload: the object is in the store when this says so. The
    /// parts on their way arrive first. At the first of them that fails
    /// the upload is given up as at any part that fails
    /// ([`given_up_apart`]): the rest are let arrive for [`PARTS_WITHIN`]
    /// and no longer, and the sender is told once the upload is given up
    /// or [`SENDER_WAITS`] on. An upload of no more parts than go at once
    /// is wholly on its way by now, so this is where a failed part of it
    /// is found, and a store that answers nothing for its other parts
    /// would else hold the sender for as long as its client allows them.
    ///
    /// Where the last part, short of a whole one, or the ending itself
    /// fails, the client gives the upload up itself, with nothing else on
    /// its way. The sender is told when the store has answered that,
    /// which the client allows what it allows a request; and where the
    /// store does not take the giving up either, the sender is told that
    /// refusal in place of the failure, and nothing else says that the
    /// upload could not be given up. That refusal is then what is judged
    /// in the failure's place: whether the store pushed back
    /// ([`pushes_back`]), and for a merge the way it failed. An ending
    /// that got no answer, whose giving up the store answers with a 404,
    /// takes no turns and is the way "no such object" toward the five
    /// alike. Held to the sender's bound, and told as what it was, it
    /// would be by parts sent by code of our own, which this is not.
    ///
    /// On a task of its own, so that a sender cancelled here leaves an
    /// object or nothing, and not parts.
    pub(crate) async fn finish(mut self) -> Result<()> {
        let Some(mut writer) = self.writer.take() else { bail!("the upload was given up") };
        let of = self.of.clone();
        let (going, awaited) = apart(&of);
        let ended = tokio::spawn(async move {
            let _going = going;
            // The wait ends at the first part that failed, with the rest
            // still on their way.
            match writer.wait_for_capacity(0).await {
                Err(failed) => {
                    given_up_apart(writer, &of).await;
                    Err(failed)
                }
                Ok(()) => writer.finish().await.map(|_| ()),
            }
        });
        // This sender's while it waits here, and nobody else's to wait for.
        let ended = ended.await;
        drop(awaited);
        ended.context("the upload stopped")??;
        Ok(())
    }

    /// Give the upload up: the store lets go of its parts. Waited for no
    /// longer than [`SENDER_WAITS`].
    pub(crate) async fn abort(mut self) {
        self.give_up().await;
    }

    /// Give two uploads up together, as a merge that has failed gives up
    /// its file and its index: whatever was sending them waits once, for
    /// the two at once, and not for one and then for the other.
    pub(crate) async fn abort_both(one: Option<Upload>, other: Option<Upload>) {
        let give_up = |upload: Option<Upload>| async move {
            if let Some(upload) = upload {
                upload.abort().await;
            }
        };
        tokio::join!(give_up(one), give_up(other));
    }

    /// On a task of its own, so that a sender cancelled meanwhile leaves
    /// nothing behind either, and so that the sender need not wait for all
    /// of it: past [`SENDER_WAITS`] the sender goes on and the task by
    /// itself, still one of those [`Upload::settled`] waits for.
    async fn give_up(&mut self) {
        if let Some(writer) = self.writer.take() {
            given_up_apart(writer, &self.of).await;
        }
    }

    /// Wait, `within` at the most, until no upload is being ended or given
    /// up by a task that nothing waits for any more: whether there is
    /// none. What a process does before it ends, so that it leaves no
    /// parts behind. An upload whose sender waits for it is not waited for
    /// here, whatever the store takes over it: it is its sender's.
    pub(crate) async fn settled(within: Duration) -> bool {
        none_left(&SETTLING, &SETTLED, within).await
    }

    /// The same of the uploads of `store`'s table by themselves: how many
    /// of them are still being ended or given up, with nothing waiting
    /// for them, after `within`. What a table that is closed waits for.
    pub(crate) async fn settled_of(store: &Store, within: Duration) -> usize {
        let Some(of) = Unwaited::held(store) else { return 0 };
        if none_left(&of.settling, &of.settled, within).await {
            return 0;
        }
        of.settling.load(SeqCst)
    }
}

impl Drop for Upload {
    /// Let go of unended: given up by a task of its own, where there is a
    /// runtime to give it one.
    fn drop(&mut self) {
        let Some(writer) = self.writer.take() else { return };
        let Ok(runtime) = Handle::try_current() else { return };
        // Nothing waits for it, from the first.
        let (going, awaited) = apart(&self.of);
        drop(awaited);
        runtime.spawn(async move {
            let _going = going;
            given_up(writer).await;
        });
    }
}

/// Send `bytes` as the object `key` in parts of `part_bytes`, `concurrency`
/// of them at once. Nothing of it is left in the store when it fails.
pub(crate) async fn put_multipart(store: &Store, key: &StorePath, bytes: Bytes, part_bytes: usize, concurrency: usize) -> Result<()> {
    let mut upload = Upload::begin(store, key, part_bytes).await?;
    let mut offset = 0;
    while offset < bytes.len() {
        let end = (offset + part_bytes).min(bytes.len());
        upload.room(concurrency).await?;
        upload.put(bytes.slice(offset..end));
        offset = end;
    }
    upload.finish().await
}

/// Store `bytes` under `key`, however many tries it takes: the rows are
/// acknowledged, and this is their only copy outside the write-ahead log.
/// The client has already sent again what failed for a moment; what it
/// gave up on is tried again here, later each time, and in its turn among
/// the uploads to the store while the store pushes back ([`Pace`]).
#[allow(clippy::too_many_arguments)]
async fn put_until_stored(store: &Store, key: &StorePath, bytes: &Bytes, threshold: usize, part_bytes: usize, part_concurrency: usize, metrics: &Metrics, to: &mut OnItsWay) {
    let pace = TablePace::of(store);
    let mut attempt = 0u32;
    loop {
        // One that waits its turn, the store pushing back, is not among
        // those being sent, and has none of their places.
        let (slot, slots) = (to.slot.take().filter(|_| !pace.pushes_back()), to.slots.clone());
        let tried = pace.tried(|| async move {
            let slot = match slot {
                Some(slot) => slot,
                None => slots.acquire_owned().await.expect("upload semaphore closed"),
            };
            match bytes.len() > threshold {
                true => put_multipart(store, key, bytes.clone(), part_bytes, part_concurrency).await?,
                false => drop(store.store.put(key, PutPayload::from(bytes.clone())).await?),
            }
            Ok(slot)
        });
        tokio::pin!(tried);
        let went = loop {
            tokio::select! {
                biased;
                went = &mut tried => break went,
                _ = tokio::time::sleep(UNANSWERED_AFTER) => to.refused.unanswered(),
            }
        };
        let err = match went {
            Ok(slot) => {
                to.slot = Some(slot);
                break;
            }
            Err(err) => err,
        };
        attempt += 1;
        metrics.upload_retries.fetch_add(1, Relaxed);
        eprintln!("upload {key} failed (attempt {attempt}): {err:#}");
        to.refused.failed(&err);
        tokio::time::sleep(Duration::from_millis(200 * u64::from(attempt.min(25)))).await;
    }
}

/// One file on its way to the store: its place among those the table has
/// there at once ([`UploadOptions::max_in_flight`]), which it has while it
/// is being sent and not while it waits to be tried again. A store that
/// refuses a table's files would else have every place, and the table's
/// workers wait behind them with their rows in hand; what bounds the files
/// that wait is the room for them ([`Waiting::way`]).
struct OnItsWay {
    slots: Arc<Semaphore>,
    slot: Option<OwnedSemaphorePermit>,
    refused: Arc<Refused>,
}

/// What the uploads to one store share of its pushing back.
///
/// The store's client sends a request again by itself: after 100 ms, twice
/// as long after each time more up to 15 s, each wait spread at random, as
/// many times as [`StoreOptions::retries`] says and for two minutes at the
/// most; a request the store refuses for having too much (429, 5xx) or
/// that got no answer. It does so for each request by itself. What is left
/// when it gives up is tried again by whoever must have the object stored,
/// each upload by itself too: a server with thirty-two uploads under way,
/// all of them refused, sent thirty-two again, and again, into a store
/// that was saying it had too much.
///
/// So the uploads to one store take turns while it pushes back. From a
/// try that the client gave up on until a try made in its turn goes
/// through, one upload is tried at a time, 200 ms after the last and twice
/// as long after each that fails, five seconds at the most. The first of
/// those that goes through lets the rest go on together. A try begun
/// before the store pushed back, which goes through afterwards, is no
/// such sign and ends nothing: a store that has too much takes some of
/// what it is sent at once and refuses the rest, so tries that were under
/// way beside the one it refused go through as a rule, and would end the
/// turns as they began. While the store takes what it is sent
/// nothing waits; after it has pushed back, an upload waits for the try
/// before it, and for no more than that once the wait since the last
/// refusal is over.
///
/// Only what the client gave up on counts, and of that only what says the
/// store has too much or is not there ([`pushes_back`]). A refusal that is
/// an answer to the request itself (a request the store calls wrong, no
/// such object, no permission, a condition not met) says nothing of how
/// much the store will take: an object refused so at every try would else
/// keep every upload to its bucket in turns.
///
/// And one table that is pushed back alone holds up no other
/// ([`TablePace`]).
///
/// One is kept for as long as an upload holds it: what it knew of a store
/// goes with the last upload to that store, and the next begins as to a
/// store that takes what it is sent.
pub(crate) struct Pace {
    /// The store, as far as it is one to whoever limits it: the bucket.
    of: String,
    /// How many tries running the store has pushed back: none while it
    /// takes what it is sent.
    pushed: std::sync::atomic::AtomicU32,
    /// When the last try it pushed back ended.
    last: Mutex<Option<tokio::time::Instant>>,
    turn: tokio::sync::Mutex<()>,
}

/// Those in use. One that no upload holds is taken out at the next look:
/// a server of many tables in directories of a disk has one for each, and
/// tables come and go.
static PACES: Mutex<Vec<std::sync::Weak<Pace>>> = Mutex::new(Vec::new());

const PUSHED_PAUSE: Duration = Duration::from_millis(200);
const PUSHED_PAUSE_MOST: Duration = Duration::from_secs(5);

/// How long after the last try the next is made, the store having pushed
/// back `pushed` tries running.
fn pause_after(pushed: u32) -> Duration {
    PUSHED_PAUSE.saturating_mul(1 << (pushed.max(1) - 1).min(16)).min(PUSHED_PAUSE_MOST)
}

/// Whether a try failed for the store's pushing back. It refused the
/// request as one too many (429) or failed it on its own side (5xx, 408),
/// as often as its client sent it; or there was no answer: no connection
/// (the store's name not found, the connection or its TLS refused), none
/// in time, or one cut off. An answer that breaks off while the client
/// reads it is one cut off: the client reads the answer to an upload's
/// ending whole before it knows what it is, gives up at once where that
/// fails, and gives the failure the kind of what ended the connection. A
/// fault put in to try the programs ([`crate::faults`]) stands for these
/// and counts.
///
/// Two of the 5xx are answers to the request itself, as a 400 is, and do
/// not count: 501, a request the store does not have, and 505, a version
/// of HTTP it does not speak. Sent again they are refused again, however
/// little the store has to do. And one refusal comes inside a 200: S3
/// answers the ending of an upload so where it has too much or fails as
/// it puts the parts together. The client takes that for a 5xx and sends
/// the ending again; what it gives up with counts. It looks for two
/// codes there, InternalError and SlowDown. A refusal inside a 200 under
/// any other it takes for the ending's answer, cannot read it as one,
/// and ends with that: a request refused for itself, with no status and
/// no kind, which does not count.
///
/// The store's client ends all of these with its one error for whatever
/// has no kind of its own, and so it ends a request the store calls wrong
/// (400). Inside that error is the client's own, which has no name
/// outside its crate. A failure to connect or to be answered is told by
/// the kind the client gives it, which has one; a status only by the
/// client's words for it, as [`too_many`] tells a 429.
/// `the_stores_own_client_says_whether_a_store_pushes_back` holds the
/// client to both.
pub(crate) fn pushes_back(err: &anyhow::Error) -> bool {
    use object_store::client::{HttpError, HttpErrorKind};
    let Some(object_store::Error::Generic { store, source }) = err.chain().find_map(|cause| cause.downcast_ref::<object_store::Error>()) else { return false };
    if *store == crate::faults::STORE {
        return true;
    }
    let mut under: Option<&(dyn std::error::Error + 'static)> = Some(source.as_ref());
    while let Some(cause) = under {
        if let Some(http) = cause.downcast_ref::<HttpError>() {
            return matches!(http.kind(), HttpErrorKind::Connect | HttpErrorKind::Request | HttpErrorKind::Timeout | HttpErrorKind::Interrupted);
        }
        let said = cause.to_string();
        if let Some(status) = status_said(&said) {
            return status == 429 || status == 408 || ((500..600).contains(&status) && status != 501 && status != 505);
        }
        if said.contains(REFUSED_IN_A_200) {
            return true;
        }
        under = cause.source();
    }
    false
}

/// The client's words for a refusal that came inside a 200, after it has
/// sent the request again as often as it may: "Server returned error
/// response: <Error><Code>InternalError</Code>...".
const REFUSED_IN_A_200: &str = "Server returned error response: ";

/// The status a try was refused with, where the store's client ended with
/// one to which it gives no kind of its own.
pub(crate) fn refused_with(err: &anyhow::Error) -> Option<u16> {
    let object_store::Error::Generic { source, .. } = err.chain().find_map(|cause| cause.downcast_ref::<object_store::Error>())? else { return None };
    let mut under: Option<&(dyn std::error::Error + 'static)> = Some(source.as_ref());
    while let Some(cause) = under {
        if let Some(status) = status_said(&cause.to_string()) {
            return Some(status);
        }
        under = cause.source();
    }
    None
}

/// The status in the client's words for a request refused: "Server
/// returned non-2xx status code: 503 Service Unavailable: SlowDown".
fn status_said(said: &str) -> Option<u16> {
    const BEFORE: &str = "Server returned non-2xx status code: ";
    let at = said.find(BEFORE)? + BEFORE.len();
    said.get(at..at + 3)?.parse().ok()
}

impl Pace {
    /// The one the uploads to `store` share: one for a bucket, whatever the
    /// table, and one for each directory of a store on disk.
    pub(crate) fn of(store: &Store) -> Arc<Pace> {
        let of = match store.url.split_once("://") {
            Some((scheme, rest)) if !matches!(scheme, "file" | "memory") => format!("{scheme}://{}", rest.split('/').next().unwrap_or(rest)),
            _ => store.url.clone(),
        };
        let mut paces = PACES.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        paces.retain(|pace| pace.strong_count() > 0);
        if let Some(pace) = paces.iter().filter_map(std::sync::Weak::upgrade).find(|pace| pace.of == of) {
            return pace;
        }
        let pace = Arc::new(Pace { of, pushed: Default::default(), last: Default::default(), turn: Default::default() });
        paces.push(Arc::downgrade(&pace));
        pace
    }

    /// Whether the uploads take turns now.
    fn pushes_back(&self) -> bool {
        self.pushed.load(Relaxed) > 0
    }

    /// A try the store pushed back has just ended.
    fn pushed_back(&self) {
        *self.last.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(tokio::time::Instant::now());
    }

    /// One try of an upload: at once while the store takes what it is
    /// sent, and in its turn while it pushes back. The turn is let go of
    /// after `most`, for the next to be tried beside a try that takes
    /// longer. Where `leaves` is there before the turn is, or before the
    /// wait in it is over, nothing has been tried and `go` is given back.
    async fn tried_unless<T, Tried: std::future::Future<Output = Result<T>>, Go: FnOnce() -> Tried>(&self, leaves: impl std::future::Future<Output = ()>, most: Duration, go: Go) -> std::result::Result<Result<T>, Go> {
        tokio::pin!(leaves);
        let turn = match self.pushed.load(Relaxed) {
            0 => None,
            _ => tokio::select! {
                biased;
                _ = &mut leaves => return Err(go),
                turn = self.turn.lock() => Some(turn),
            },
        };
        // Whoever had the turn before may have got through.
        let pushed = self.pushed.load(Relaxed);
        let Some(turn) = turn.filter(|_| pushed > 0) else {
            let went = go().await;
            if went.as_ref().is_err_and(pushes_back) {
                self.pushed_back();
                if self.pushed.compare_exchange(0, 1, Relaxed, Relaxed).is_ok() {
                    eprintln!("{} pushes back: uploads to it are tried one at a time, until one that is tried so goes through", self.of);
                }
            }
            return Ok(went);
        };
        // So long after the last try it pushed back, and at once where
        // that is over: a store that pushed back an hour ago, with
        // nothing sent to it since, is not waited for now.
        let last = *self.last.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(last) = last {
            tokio::select! {
                biased;
                _ = &mut leaves => return Err(go),
                _ = tokio::time::sleep_until(last + pause_after(pushed)) => {}
            }
        }
        let going = go();
        tokio::pin!(going);
        let went = tokio::select! {
            biased;
            went = &mut going => went,
            _ = tokio::time::sleep(most) => {
                drop(turn);
                going.await
            }
        };
        match &went {
            Ok(_) => {
                if self.pushed.swap(0, Relaxed) > 0 {
                    eprintln!("uploads to {} go through again", self.of);
                }
            }
            Err(err) if pushes_back(err) => {
                self.pushed_back();
                self.pushed.store(pushed.saturating_add(1), Relaxed);
            }
            Err(_) => {}
        }
        Ok(went)
    }

    /// The same for whom nothing makes leave.
    #[cfg(test)]
    pub(crate) async fn tried<T, Tried: std::future::Future<Output = Result<T>>>(&self, go: impl FnOnce() -> Tried) -> Result<T> {
        let Ok(went) = self.tried_unless(std::future::pending(), Duration::MAX, go).await else { unreachable!("nothing made it leave") };
        went
    }
}

/// How long a table's uploads have failed for the store's pushing back,
/// with none stored in between, before they take turns of their own.
const APART_AFTER: Duration = Duration::from_secs(5);
/// How long an upload in its bucket's turns has its turn to itself.
const TURN_AT_MOST: Duration = Duration::from_secs(2);

/// One table's part in the turns of its bucket ([`Pace`]).
///
/// A store may push back for one table alone: S3 limits requests by the
/// beginning of their names, and a table is a beginning of its own. Its
/// uploads fail in every turn they have, and each has the turn for as long
/// as the store's client goes on by itself, which is seconds. Those of the
/// server's other tables, which the store would take, waited behind them:
/// with one table's prefix answered 503 the others had no file stored for 35
/// s at a time. So a table whose uploads have only failed for
/// [`APART_AFTER`] takes turns of its own, one try at a time, and is out of
/// the bucket's until one of them goes through. While a whole bucket pushes
/// back that is one try at a time for each table that has files for it. And
/// one try holds up the bucket's next for [`TURN_AT_MOST`].
pub(crate) struct TablePace {
    of: String,
    bucket: Arc<Pace>,
    own: Arc<Pace>,
    /// Since when its tries have only failed, if the last one did.
    since: Mutex<Option<tokio::time::Instant>>,
    apart: tokio::sync::watch::Sender<bool>,
}

/// Those in use, as [`PACES`] are kept.
static TABLES: Mutex<Vec<std::sync::Weak<TablePace>>> = Mutex::new(Vec::new());

impl TablePace {
    /// The one of all the uploads of the table `store` is of.
    pub(crate) fn of(store: &Store) -> Arc<TablePace> {
        let mut tables = TABLES.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        tables.retain(|table| table.strong_count() > 0);
        if let Some(table) = tables.iter().filter_map(std::sync::Weak::upgrade).find(|table| table.of == store.url) {
            return table;
        }
        let own = Arc::new(Pace { of: format!("the table at {}", store.url), pushed: Default::default(), last: Default::default(), turn: Default::default() });
        let table = Arc::new(TablePace { of: store.url.clone(), bucket: Pace::of(store), own, since: Mutex::new(None), apart: tokio::sync::watch::Sender::new(false) });
        tables.push(Arc::downgrade(&table));
        table
    }

    /// Whether the table's uploads take turns now.
    fn pushes_back(&self) -> bool {
        match *self.apart.borrow() {
            true => self.own.pushes_back(),
            false => self.bucket.pushes_back(),
        }
    }

    /// One try of an upload of the table's: at once while the store takes
    /// what it is sent, and in its turn while it pushes back.
    pub(crate) async fn tried<T, Tried: std::future::Future<Output = Result<T>>>(&self, go: impl FnOnce() -> Tried) -> Result<T> {
        let begun = std::sync::OnceLock::new();
        let mut go = || {
            let _ = begun.set(tokio::time::Instant::now());
            go()
        };
        let mut apart = self.apart.subscribe();
        let went = loop {
            let by_itself = *apart.borrow_and_update();
            let tried = match by_itself {
                true => self.own.tried_unless(std::future::pending(), Duration::MAX, go).await,
                false => {
                    let leaves = async {
                        // Its sender is this table's, and there.
                        let _ = apart.changed().await;
                    };
                    self.bucket.tried_unless(leaves, TURN_AT_MOST, go).await
                }
            };
            match tried {
                Ok(went) => break went,
                Err(back) => go = back,
            }
        };
        let mut since = self.since.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        match &went {
            Ok(_) => {
                *since = None;
                self.apart.send_if_modified(std::mem::take);
            }
            Err(err) if pushes_back(err) => {
                let from = *since.get_or_insert(*begun.get().expect("it was tried"));
                if from.elapsed() >= APART_AFTER && self.apart.send_if_modified(|apart| !std::mem::replace(apart, true)) {
                    self.own.pushed_back();
                    self.own.pushed.store(1, Relaxed);
                    eprintln!("the store has pushed back every upload of {} for {:.0} s: they take turns of their own, and those of other tables do not wait for them", self.own.of, from.elapsed().as_secs_f64());
                }
            }
            Err(_) => {}
        }
        went
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// A store that counts the uploads in parts begun in it, ended and
    /// given up, refuses every part of an upload from the one numbered
    /// `fails_from` on, and holds the ending of an upload while `held`
    /// says so.
    #[derive(Debug)]
    pub(crate) struct Sent {
        inner: Arc<dyn ObjectStore>,
        fails_from: u64,
        begun: Arc<AtomicU64>,
        ended: Arc<AtomicU64>,
        given_up: Arc<AtomicU64>,
        held: Arc<tokio::sync::watch::Sender<bool>>,
        /// How long the store takes over a part once it has been sent one,
        /// in milliseconds, and the parts that it stored after their
        /// upload had been given up.
        pub(crate) slow_ms: AtomicU64,
        late: Arc<AtomicU64>,
        /// While this says so the store never answers a giving up, and how
        /// many of those have been let go of unanswered.
        pub(crate) silent: Arc<std::sync::atomic::AtomicBool>,
        unanswered: Arc<AtomicU64>,
        /// An object that is refused whenever it is put whole, as a
        /// request the store calls wrong, and how often it has been.
        wrong: Mutex<Option<StorePath>>,
        wronged: AtomicU64,
        /// While this says so every object put whole is refused as by a
        /// store that has too much, and how many have been.
        pub(crate) refusing: std::sync::atomic::AtomicBool,
        refused: AtomicU64,
    }

    impl Sent {
        pub(crate) fn over(fails_from: u64) -> (Store, Arc<Sent>) {
            let sent = Arc::new(Sent { inner: Arc::new(object_store::memory::InMemory::new()), fails_from, begun: Default::default(), ended: Default::default(), given_up: Default::default(), slow_ms: Default::default(), late: Default::default(), silent: Default::default(), unanswered: Default::default(), wrong: Default::default(), wronged: Default::default(), held: Arc::new(tokio::sync::watch::channel(false).0), refusing: Default::default(), refused: Default::default() });
            // Each a table of its own, as far as its uploads are counted.
            static MADE: AtomicU64 = AtomicU64::new(0);
            (Store { store: sent.clone(), prefix: String::new(), url: format!("memory:///sent/{}", MADE.fetch_add(1, Relaxed)), pointer: None, again: None }, sent)
        }

        /// The uploads begun, ended and given up.
        pub(crate) fn counted(&self) -> (u64, u64, u64) {
            (self.begun.load(Relaxed), self.ended.load(Relaxed), self.given_up.load(Relaxed))
        }
    }

    impl std::fmt::Display for Sent {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "sent({})", self.inner)
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for Sent {
        async fn put_opts(&self, location: &StorePath, payload: PutPayload, opts: object_store::PutOptions) -> object_store::Result<object_store::PutResult> {
            if self.wrong.lock().unwrap().as_ref() == Some(location) {
                self.wronged.fetch_add(1, Relaxed);
                return Err(object_store::Error::Generic { store: "sent", source: "Error performing PUT in 12ms - Server returned non-2xx status code: 400 Bad Request: InvalidArgument".into() });
            }
            if self.refusing.load(Relaxed) {
                tokio::time::sleep(Duration::from_millis(self.slow_ms.load(Relaxed))).await;
                // As long in the answering as lets the tries made together be under way together.
                tokio::time::sleep(Duration::from_millis(50)).await;
                self.refused.fetch_add(1, Relaxed);
                return Err(object_store::Error::Generic { store: "sent", source: "Error performing PUT after 6 retries - Server returned non-2xx status code: 503 Service Unavailable: SlowDown".into() });
            }
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(&self, location: &StorePath, opts: object_store::PutMultipartOptions) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            let upload = self.inner.put_multipart_opts(location, opts).await?;
            self.begun.fetch_add(1, Relaxed);
            Ok(Box::new(SentUpload { upload, parts: 0, fails_from: self.fails_from, ended: self.ended.clone(), given_up: self.given_up.clone(), held: self.held.clone(), slow: Duration::from_millis(self.slow_ms.load(Relaxed)), late: self.late.clone(), gone: Default::default(), silent: self.silent.clone(), unanswered: self.unanswered.clone() }))
        }

        async fn get_opts(&self, location: &StorePath, options: object_store::GetOptions) -> object_store::Result<object_store::GetResult> {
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
    struct SentUpload {
        upload: Box<dyn object_store::MultipartUpload>,
        parts: u64,
        fails_from: u64,
        ended: Arc<AtomicU64>,
        given_up: Arc<AtomicU64>,
        held: Arc<tokio::sync::watch::Sender<bool>>,
        slow: Duration,
        late: Arc<AtomicU64>,
        gone: Arc<std::sync::atomic::AtomicBool>,
        silent: Arc<std::sync::atomic::AtomicBool>,
        unanswered: Arc<AtomicU64>,
    }

    /// Counts a giving up that is let go of with no answer.
    struct Unanswered(Arc<AtomicU64>);

    impl Drop for Unanswered {
        fn drop(&mut self) {
            self.0.fetch_add(1, Relaxed);
        }
    }

    #[async_trait::async_trait]
    impl object_store::MultipartUpload for SentUpload {
        fn put_part(&mut self, data: PutPayload) -> object_store::UploadPart {
            self.parts += 1;
            if self.parts >= self.fails_from {
                let refused = object_store::Error::Generic { store: "sent", source: format!("Server returned non-2xx status code: 503 Service Unavailable: part {}", self.parts).into() };
                return Box::pin(async move { Err(refused) });
            }
            let part = self.upload.put_part(data);
            if self.slow.is_zero() {
                return part;
            }
            // A store goes on with a part it has been sent, whether or not
            // its sender still waits for the answer.
            let (slow, late, gone) = (self.slow, self.late.clone(), self.gone.clone());
            let stored = tokio::spawn(async move {
                tokio::time::sleep(slow).await;
                if gone.load(Relaxed) {
                    late.fetch_add(1, Relaxed);
                }
                part.await
            });
            Box::pin(async move {
                match stored.await {
                    Ok(put) => put,
                    Err(err) => Err(object_store::Error::Generic { store: "sent", source: Box::new(err) }),
                }
            })
        }

        async fn complete(&mut self) -> object_store::Result<object_store::PutResult> {
            let mut held = self.held.subscribe();
            let _ = held.wait_for(|held| !*held).await;
            let put = self.upload.complete().await?;
            self.ended.fetch_add(1, Relaxed);
            Ok(put)
        }

        async fn abort(&mut self) -> object_store::Result<()> {
            self.gone.store(true, Relaxed);
            if self.silent.load(Relaxed) {
                let _unanswered = Unanswered(self.unanswered.clone());
                return std::future::pending().await;
            }
            self.given_up.fetch_add(1, Relaxed);
            self.upload.abort().await
        }
    }

    /// A file on its way that has no place yet, of a table with room.
    fn on_its_way(metrics: &Arc<Metrics>) -> OnItsWay {
        OnItsWay { slots: Arc::new(Semaphore::new(64)), slot: None, refused: Refused::new("a table".into(), metrics.clone(), Waiting::new(1, 0, 1)) }
    }

    /// One table's uploads are pushed back and those of another in the same
    /// bucket are not. The first come to take turns of their own, and the
    /// other table's wait no longer than one turn for them, and then not at
    /// all; once a try of the first goes through its uploads are among the
    /// bucket's again.
    #[tokio::test(start_paused = true)]
    async fn a_table_that_is_pushed_back_alone_holds_up_no_other_of_its_bucket() {
        let ((theirs, sent), (other, _)) = (Sent::over(u64::MAX), Sent::over(u64::MAX));
        let (theirs, other) = (Store { url: "s3://shared-turns/refused".into(), ..theirs }, Store { url: "s3://shared-turns/taken".into(), ..other });
        let (metrics, bytes) = (Arc::new(Metrics::default()), Bytes::from(vec![7u8; 512]));
        let (their_pace, other_pace) = (TablePace::of(&theirs), TablePace::of(&other));
        assert!(Arc::ptr_eq(&their_pace.bucket, &other_pace.bucket) && Arc::ptr_eq(&their_pace, &TablePace::of(&theirs)));
        sent.refusing.store(true, Relaxed);
        // Six of the store's client's own tries are a while.
        sent.slow_ms.store(6000, Relaxed);
        let uploads: Vec<_> = (0..12)
            .map(|upload| {
                let (store, bytes, metrics) = (theirs.clone(), bytes.clone(), metrics.clone());
                tokio::spawn(async move { put_until_stored(&store, &store.key(&format!("data/{upload}")), &bytes, usize::MAX, 1024, 2, &metrics, &mut on_its_way(&metrics)).await })
            })
            .collect();
        let mut longest = Duration::ZERO;
        for upload in 0..120 {
            let began = tokio::time::Instant::now();
            put_until_stored(&other, &other.key(&format!("data/{upload}")), &bytes, usize::MAX, 1024, 2, &metrics, &mut on_its_way(&metrics)).await;
            longest = longest.max(began.elapsed());
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        assert!(longest <= TURN_AT_MOST + PUSHED_PAUSE * 2, "an upload of another table waited {longest:?}");
        assert!(*their_pace.apart.borrow() && !*other_pace.apart.borrow());
        // One at a time: the twelve that were under way together, and then
        // one every six seconds and its pause.
        let refused = sent.refused.load(Relaxed);
        assert!((14..=22).contains(&refused), "{refused} tries of the table that is pushed back");
        // One that comes now has a place among those being sent, and leaves
        // it to another for as long as it waits for its turn.
        let slots = Arc::new(Semaphore::new(1));
        let mut to = OnItsWay { slots: slots.clone(), slot: slots.clone().try_acquire_owned().ok(), ..on_its_way(&metrics) };
        let (store, late, theirs) = (theirs.clone(), bytes.clone(), metrics.clone());
        let late = tokio::spawn(async move { put_until_stored(&store, &store.key("data/late"), &late, usize::MAX, 1024, 2, &theirs, &mut to).await });
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert_eq!(slots.available_permits(), 1);
        sent.refusing.store(false, Relaxed);
        for upload in uploads.into_iter().chain([late]) {
            upload.await.unwrap();
        }
        assert!(!*their_pace.apart.borrow() && !their_pace.pushes_back());
    }

    /// While a store pushes back, the uploads to it take turns: after the
    /// tries it refused, one upload is tried at a time, later each time,
    /// until one goes through, and then the rest go on together. Twelve
    /// uploads refused for a second and a half are refused fourteen times
    /// between them, where each trying by itself they were refused four
    /// times each.
    #[tokio::test(start_paused = true)]
    async fn uploads_to_a_store_that_pushes_back_take_turns() {
        use futures_util::TryStreamExt;
        assert_eq!([1, 2, 3, 5, 6, 40].map(|pushed| pause_after(pushed).as_millis()), [200, 400, 800, 3200, 5000, 5000]);
        let refused = |status: &str| object_store::Error::Generic { store: "S3", source: format!("Error performing PUT in 3.1s, after 6 retries, max_retries: 6, retry_timeout: 120s  - Server returned non-2xx status code: {status}").into() };
        for (status, pushes) in [("503 Service Unavailable: SlowDown", true), ("500 Internal Server Error", true), ("429 Too Many Requests", true), ("408 Request Timeout", true), ("400 Bad Request: InvalidArgument", false), ("405 Method Not Allowed", false)] {
            assert_eq!((pushes_back(&anyhow::Error::new(refused(status))), pushes_back(&anyhow::Error::new(refused(status)).context("put data/a"))), (pushes, pushes), "{status}");
        }
        assert!(!pushes_back(&anyhow::Error::new(object_store::Error::Generic { store: "S3", source: "something else".into() })));
        assert!(pushes_back(&anyhow::Error::new(object_store::Error::Generic { store: crate::faults::STORE, source: "a fault".into() })));
        assert!(!pushes_back(&anyhow::Error::new(object_store::Error::NotFound { path: "a".into(), source: "none".into() })) && !pushes_back(&anyhow::anyhow!("no")));

        let (store, sent) = Sent::over(u64::MAX);
        let store = Store { url: "memory:///pushing-back".into(), ..store };
        let metrics = Arc::new(Metrics::default());
        let bytes = Bytes::from(vec![7u8; 512]);
        let pace = Pace::of(&store);

        // One object that the store calls wrong at every try: tried again
        // and again by itself, and nothing else waits for it.
        *sent.wrong.lock().unwrap() = Some(store.key("data/wrong"));
        let wrong = {
            let (store, bytes, metrics) = (store.clone(), bytes.clone(), metrics.clone());
            tokio::spawn(async move { put_until_stored(&store, &store.key("data/wrong"), &bytes, usize::MAX, 1024, 2, &metrics, &mut on_its_way(&metrics)).await })
        };
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert!(sent.wronged.load(Relaxed) >= 3, "{}", sent.wronged.load(Relaxed));
        assert_eq!(pace.pushed.load(Relaxed), 0, "a request the store calls wrong put its bucket in turns");
        let began = tokio::time::Instant::now();
        put_until_stored(&store, &store.key("data/right"), &bytes, usize::MAX, 1024, 2, &metrics, &mut on_its_way(&metrics)).await;
        assert_eq!(began.elapsed(), Duration::ZERO);
        wrong.abort();
        let _ = wrong.await;
        *sent.wrong.lock().unwrap() = None;
        store.store.delete(&store.key("data/right")).await.unwrap();
        let tried_before = metrics.upload_retries.swap(0, Relaxed);
        assert!(tried_before >= 3);

        sent.refusing.store(true, Relaxed);
        let uploads: Vec<_> = (0..12)
            .map(|upload| {
                let (store, bytes, metrics) = (store.clone(), bytes.clone(), metrics.clone());
                tokio::spawn(async move { put_until_stored(&store, &store.key(&format!("data/{upload}")), &bytes, usize::MAX, 1024, 2, &metrics, &mut on_its_way(&metrics)).await })
            })
            .collect();
        tokio::time::sleep(Duration::from_millis(1500)).await;
        let refused = sent.refused.load(Relaxed);
        assert_eq!(refused, 14, "the twelve that were under way together, and two tries after them");
        assert!(pace.pushed.load(Relaxed) > 0);
        // The store takes what it is sent again: the next in turn goes
        // through, and all of them are stored.
        sent.refusing.store(false, Relaxed);
        for upload in uploads {
            upload.await.unwrap();
        }
        assert_eq!(store.store.list(None).try_collect::<Vec<_>>().await.unwrap().len(), 12);
        assert_eq!((sent.refused.load(Relaxed), pace.pushed.load(Relaxed), metrics.upload_retries.load(Relaxed)), (refused, 0, refused));

        // A store that pushed back long ago, with nothing sent to it since:
        // the next upload is in turn, and is not made to wait.
        pace.pushed_back();
        pace.pushed.store(6, Relaxed);
        tokio::time::sleep(Duration::from_secs(3600)).await;
        let began = tokio::time::Instant::now();
        pace.tried(|| async { Ok(()) }).await.unwrap();
        assert_eq!((began.elapsed(), pace.pushed.load(Relaxed)), (Duration::ZERO, 0));
        // And one that pushed back just now is waited for.
        pace.pushed_back();
        pace.pushed.store(6, Relaxed);
        let began = tokio::time::Instant::now();
        pace.tried(|| async { Ok(()) }).await.unwrap();
        assert!(began.elapsed() >= PUSHED_PAUSE_MOST && began.elapsed() < PUSHED_PAUSE_MOST + Duration::from_millis(10), "{:?}", began.elapsed());

        // One pace for a bucket, whatever the table in it.
        let of = |url: &str| Pace::of(&Store { url: url.into(), ..store.clone() }).of.clone();
        assert_eq!((of("s3://bucket/a/logs"), of("s3://bucket/b"), of("file:///tmp/a/logs")), ("s3://bucket".to_owned(), "s3://bucket".to_owned(), "file:///tmp/a/logs".to_owned()));
        // The same one while an upload holds it, and none kept when none
        // does: a thousand tables in directories that have come and gone
        // leave nothing.
        let held = Pace::of(&Store { url: "file:///tmp/held/logs".into(), ..store.clone() });
        assert!(Arc::ptr_eq(&held, &Pace::of(&Store { url: "file:///tmp/held/logs".into(), ..store.clone() })));
        let kept_before = PACES.lock().unwrap().len();
        for table in 0..1000 {
            drop(Pace::of(&Store { url: format!("file:///tmp/gone/{table}/logs"), ..store.clone() }));
        }
        let kept = PACES.lock().unwrap().len();
        assert!(kept < kept_before + 500, "{kept} kept, {kept_before} before");
    }

    /// What tells a store that pushes back from a request that is refused
    /// for itself reads the errors of the store's own client, which names
    /// neither: here that client is answered each way by a server, or not
    /// answered, and what it ends with is told for what it is.
    #[tokio::test]
    async fn the_stores_own_client_says_whether_a_store_pushes_back() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        // What the server answers each request with, in turn: nothing at
        // all where it is told so, and an answer marked as cut is sent as
        // far as it goes and the connection closed.
        let answers: Arc<Mutex<std::collections::VecDeque<Option<&'static str>>>> = Arc::new(Mutex::new(Default::default()));
        let server = {
            let answers = answers.clone();
            tokio::spawn(async move {
                loop {
                    let (mut socket, _) = listener.accept().await.unwrap();
                    let answers = answers.clone();
                    tokio::spawn(async move {
                        let (mut read, mut buf) = (Vec::new(), [0u8; 4096]);
                        loop {
                            let head = loop {
                                if let Some(at) = read.windows(4).position(|four| four == b"\r\n\r\n") {
                                    break at + 4;
                                }
                                match socket.read(&mut buf).await {
                                    Ok(0) | Err(_) => return,
                                    Ok(n) => read.extend_from_slice(&buf[..n]),
                                }
                            };
                            let said = String::from_utf8_lossy(&read[..head]).to_lowercase();
                            let length: usize = said.lines().find_map(|line| line.strip_prefix("content-length:")).and_then(|length| length.trim().parse().ok()).unwrap_or(0);
                            while read.len() < head + length {
                                match socket.read(&mut buf).await {
                                    Ok(0) | Err(_) => return,
                                    Ok(n) => read.extend_from_slice(&buf[..n]),
                                }
                            }
                            read.drain(..head + length);
                            let answer = answers.lock().unwrap().pop_front().unwrap_or(Some("HTTP/1.1 500 Internal Server Error\r\ncontent-length: 0\r\n\r\n"));
                            let Some(answer) = answer else { return std::future::pending().await };
                            let (answer, cut) = answer.strip_prefix("CUT ").map_or((answer, false), |answer| (answer, true));
                            if socket.write_all(answer.as_bytes()).await.is_err() || cut {
                                return;
                            }
                        }
                    });
                }
            })
        };
        // An answer that comes is waited for as long as it takes, on
        // however busy a machine; only the request that is to have none
        // is given a short time for it.
        let client = |port: u16, within: Duration| -> Arc<dyn ObjectStore> {
            Arc::new(
                AmazonS3Builder::new()
                    .with_endpoint(format!("http://127.0.0.1:{port}"))
                    .with_bucket_name("bucket")
                    .with_region("us-west-2")
                    .with_access_key_id("none")
                    .with_secret_access_key("none")
                    .with_retry(RetryConfig { max_retries: 0, ..Default::default() })
                    .with_client_options(ClientOptions::new().with_allow_http(true).with_timeout(within))
                    .build()
                    .unwrap(),
            )
        };
        let (store, name) = (client(port, Duration::from_secs(600)), StorePath::from("table/data/a.parquet"));
        let put = |store: Arc<dyn ObjectStore>| {
            let name = name.clone();
            async move { store.put(&name, PutPayload::from(Bytes::from_static(b"rows"))).await.map(|_| ()).map_err(anyhow::Error::new) }
        };
        let statuses = [
            ("503 Service Unavailable", true),
            ("500 Internal Server Error", true),
            ("502 Bad Gateway", true),
            ("429 Too Many Requests", true),
            ("408 Request Timeout", true),
            ("501 Not Implemented", false),
            ("505 HTTP Version Not Supported", false),
            ("400 Bad Request", false),
            ("403 Forbidden", false),
            ("404 Not Found", false),
            ("409 Conflict", false),
            ("412 Precondition Failed", false),
        ];
        for (status, pushes) in statuses {
            let answer: &'static str = format!("HTTP/1.1 {status}\r\ncontent-length: 4\r\n\r\nwhy?").leak();
            answers.lock().unwrap().push_back(Some(answer));
            let err = put(store.clone()).await.unwrap_err();
            assert_eq!(pushes_back(&err), pushes, "{status}: {err:#}");
        }
        // Taken.
        let taken = "HTTP/1.1 200 OK\r\ncontent-length: 0\r\netag: \"abc\"\r\n\r\n";
        answers.lock().unwrap().push_back(Some(taken));
        put(store.clone()).await.unwrap();
        // The ending of an upload refused inside a 200, as S3 refuses it
        // where it has too much: the upload begun and a part of it taken,
        // and then that answer to its ending.
        let with = |body: &str| -> &'static str { format!("HTTP/1.1 200 OK\r\ncontent-length: {}\r\n\r\n{body}", body.len()).leak() };
        let begun = with("<InitiateMultipartUploadResult><Bucket>bucket</Bucket><Key>table/data/a.parquet</Key><UploadId>one</UploadId></InitiateMultipartUploadResult>");
        let refused = with("<Error><Code>SlowDown</Code><Message>Please reduce your request rate.</Message></Error>");
        answers.lock().unwrap().extend([Some(begun), Some(taken), Some(refused)]);
        let mut upload = store.put_multipart(&name).await.unwrap();
        upload.put_part(PutPayload::from(Bytes::from_static(b"rows"))).await.unwrap();
        let err = anyhow::Error::new(upload.complete().await.unwrap_err());
        assert!(pushes_back(&err) && format!("{err:#}").contains(REFUSED_IN_A_200), "an ending refused inside a 200: {err:#}");
        // The answer to an ending cut off while the client reads it: the
        // store said 200 and how long its answer is, sent the beginning
        // and closed. The client reads that answer whole before it knows
        // what it is, and gives up at once where it cannot. An answer cut
        // off, as one to any request is.
        let cut: &'static str = "CUT HTTP/1.1 200 OK\r\ncontent-length: 400\r\n\r\n<CompleteMultipartUploadResult><Bucket>bucket</Bucket>";
        answers.lock().unwrap().extend([Some(begun), Some(taken), Some(cut)]);
        let mut upload = store.put_multipart(&name).await.unwrap();
        upload.put_part(PutPayload::from(Bytes::from_static(b"rows"))).await.unwrap();
        let err = anyhow::Error::new(upload.complete().await.unwrap_err());
        // With no status: an answer the server here gives to a request it
        // was told nothing of is a 500, which would count as well.
        assert!(pushes_back(&err) && refused_with(&err).is_none(), "the answer to an ending cut off: {err:#}");
        // A refusal inside a 200 under a code the client does not look
        // for: it takes the answer for the ending's, cannot read it as
        // one, and ends with that. To us a request the store refused for
        // itself, with no status: no pushing back.
        let other = with("<Error><Code>ServiceUnavailable</Code><Message>Please try again.</Message></Error>");
        answers.lock().unwrap().extend([Some(begun), Some(taken), Some(other)]);
        let mut upload = store.put_multipart(&name).await.unwrap();
        upload.put_part(PutPayload::from(Bytes::from_static(b"rows"))).await.unwrap();
        let err = anyhow::Error::new(upload.complete().await.unwrap_err());
        assert!(!pushes_back(&err) && refused_with(&err).is_none() && !format!("{err:#}").contains(REFUSED_IN_A_200), "an ending refused inside a 200 under another code: {err:#}");
        // No answer in time, and nobody there.
        answers.lock().unwrap().push_back(None);
        let err = put(client(port, Duration::from_millis(300))).await.unwrap_err();
        assert!(pushes_back(&err), "no answer: {err:#}");
        server.abort();
        let _ = server.await;
        let nobody = {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            listener.local_addr().unwrap().port()
        };
        let err = put(client(nobody, Duration::from_secs(600))).await.unwrap_err();
        assert!(pushes_back(&err), "nobody there: {err:#}");
    }

    /// An upload in parts that will not be ended is given up in the store,
    /// which else keeps its parts: when one of its parts fails, when it is
    /// let go of unended, and when its sender gives it up. One whose
    /// sender is cancelled while it is being ended is ended all the same.
    /// By a clock that stands still while anything is at work, so that no
    /// wait here is lost on a busy machine.
    #[tokio::test(start_paused = true)]
    async fn an_upload_that_is_not_ended_is_given_up() {
        use futures_util::TryStreamExt;
        let bytes = Bytes::from(vec![7u8; 5 * 1024]);
        // What tasks of their own do is waited for by what this store
        // counts: other tests' uploads settle beside this one's.
        async fn comes_to(sent: &Sent, counted: (u64, u64, u64)) {
            let began = Moment::now();
            while sent.counted() != counted {
                assert!(began.elapsed() < Duration::from_secs(10), "{:?}, not {counted:?}", sent.counted());
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
        let listed = |store: Store| async move { store.store.list(None).try_collect::<Vec<_>>().await.unwrap().len() };

        // Whole: begun and ended, and the object is there.
        let (store, sent) = Sent::over(u64::MAX);
        put_multipart(&store, &store.key("whole"), bytes.clone(), 1024, 2).await.unwrap();
        assert_eq!((sent.counted(), listed(store.clone()).await), ((1, 1, 0), 1));

        // Its third part refused, while its sender still has parts to send
        // and then at its end: given up, and nothing of it is there. And
        // where the third is its last and short of a part: that one is
        // sent as the upload is ended, by the store's client, which gives
        // the upload up itself when it fails.
        for sent_bytes in [5 * 1024, 3 * 1024, 2 * 1024 + 512] {
            let (store, sent) = Sent::over(3);
            let failed = put_multipart(&store, &store.key("refused"), bytes.slice(..sent_bytes), 1024, 1).await.unwrap_err();
            assert!(format!("{failed:#}").contains("503"), "{failed:#}");
            assert_eq!((sent.counted(), listed(store.clone()).await), ((1, 0, 1), 0), "{sent_bytes} bytes");
        }

        // Let go of unended, as by a task that is cancelled: given up by a
        // task of its own, which is waited for.
        let (store, sent) = Sent::over(u64::MAX);
        let mut upload = Upload::begin(&store, &store.key("let-go"), 1024).await.unwrap();
        upload.room(2).await.unwrap();
        upload.put(bytes.slice(..1024));
        drop(upload);
        comes_to(&sent, (1, 0, 1)).await;
        assert_eq!(listed(store.clone()).await, 0);

        // Given up by its sender.
        let (store, sent) = Sent::over(u64::MAX);
        let mut upload = Upload::begin(&store, &store.key("given-up"), 1024).await.unwrap();
        upload.put(bytes.slice(..1024));
        upload.abort().await;
        assert_eq!((sent.counted(), listed(store.clone()).await), ((1, 0, 1), 0));

        // Its sender cancelled while it is being ended: the ending goes on,
        // and the object is there.
        let (store, sent) = Sent::over(u64::MAX);
        sent.held.send_replace(true);
        let mut upload = Upload::begin(&store, &store.key("ended-alone"), 1024).await.unwrap();
        upload.put(bytes.slice(..1024));
        let sender = tokio::spawn(upload.finish());
        tokio::time::sleep(Duration::from_millis(100)).await;
        sender.abort();
        assert!(sender.await.unwrap_err().is_cancelled());
        assert_eq!(Upload::settled_of(&store, Duration::from_millis(100)).await, 1, "an upload still being ended was not waited for");
        sent.held.send_replace(false);
        comes_to(&sent, (1, 1, 0)).await;
        assert_eq!(listed(store.clone()).await, 1);
    }

    /// A store keeps a part that reaches it after its upload was given up,
    /// and the upload with it. So an upload is given up once none of its
    /// parts is on its way: where a part of it is refused while others are
    /// being sent, or at its end, and where its sender gives it up or lets
    /// go of it. The store here takes a tenth of a second over a part, by
    /// a clock that stands still while anything is at work.
    #[tokio::test(start_paused = true)]
    async fn an_upload_is_given_up_once_none_of_its_parts_is_on_its_way() {
        let bytes = Bytes::from(vec![7u8; 6 * 1024]);
        let slow = |fails_from: u64| {
            let (store, sent) = Sent::over(fails_from);
            sent.slow_ms.store(100, Relaxed);
            (store, sent)
        };
        // Given up, and nothing of it stored afterwards, however long the
        // store is given.
        async fn none_late(sent: &Sent, what: &str) {
            let began = Moment::now();
            while sent.counted() != (1, 0, 1) {
                assert!(began.elapsed() < Duration::from_secs(10), "{what}: {:?}", sent.counted());
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            tokio::time::sleep(Duration::from_millis(300)).await;
            assert_eq!(sent.late.load(Relaxed), 0, "{what}: parts were stored after their upload had been given up");
        }

        // Its third part refused, with two on their way and more to send.
        let (store, sent) = slow(3);
        put_multipart(&store, &store.key("refused"), bytes.clone(), 1024, 2).await.unwrap_err();
        none_late(&sent, "a part refused").await;

        // Its third and last part refused, which its end finds.
        let (store, sent) = slow(3);
        put_multipart(&store, &store.key("refused-last"), bytes.slice(..3 * 1024), 1024, 8).await.unwrap_err();
        none_late(&sent, "the last part refused").await;

        // Given up by its sender with three parts on their way.
        let (store, sent) = slow(u64::MAX);
        let mut upload = Upload::begin(&store, &store.key("given-up"), 1024).await.unwrap();
        upload.put(bytes.slice(..3 * 1024));
        upload.abort().await;
        none_late(&sent, "given up by its sender").await;

        // Let go of with three parts on their way.
        let (store, sent) = slow(u64::MAX);
        let mut upload = Upload::begin(&store, &store.key("let-go"), 1024).await.unwrap();
        upload.put(bytes.slice(..3 * 1024));
        drop(upload);
        none_late(&sent, "let go of").await;
    }

    /// What a table that is closed waits for, and a program that ends, is
    /// the uploads that are being ended or given up with nothing waiting
    /// for them. One whose sender still waits for it is none of those,
    /// however long the store takes over it: a server of many tables has
    /// such uploads at any moment. Let go of by its sender, it is: one of
    /// its table's, and one of its process's. Asked of the table's count,
    /// which no other test moves, by a clock that stands still.
    #[tokio::test(start_paused = true)]
    async fn an_upload_its_sender_waits_for_is_nobody_elses_to_wait_for() {
        let (store, sent) = Sent::over(u64::MAX);
        sent.held.send_replace(true);
        let sender = {
            let store = store.clone();
            tokio::spawn(async move { put_multipart(&store, &store.key("slow"), Bytes::from(vec![7u8; 3 * 1024]), 1024, 2).await })
        };
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(sent.counted(), (1, 0, 0));
        assert_eq!(Upload::settled_of(&store, Duration::from_secs(5)).await, 0, "an upload that its sender waits for was waited for");
        sender.abort();
        assert!(sender.await.unwrap_err().is_cancelled());
        assert_eq!(Upload::settled_of(&store, Duration::from_millis(100)).await, 1, "an upload being ended by itself was not waited for");
        assert!(!Upload::settled(Duration::from_millis(100)).await, "an upload being ended by itself was not waited for by its process");
        // Another table has none to wait for meanwhile.
        let (other, _) = Sent::over(u64::MAX);
        assert_eq!(Upload::settled_of(&other, Duration::ZERO).await, 0);
        sent.held.send_replace(false);
        assert_eq!(Upload::settled_of(&store, Duration::from_secs(5)).await, 0);
        assert_eq!(sent.counted(), (1, 1, 0));
    }

    /// A store that never answers a giving up holds the upload's sender
    /// for [`SENDER_WAITS`] and no longer, and with it whoever is in turn
    /// behind that sender while the store pushes back. The giving up goes
    /// on by its own task, one of those a closing program waits for, and
    /// lets go of the store after [`ANSWER_WITHIN`]. Parts that never
    /// arrive hold a giving up for [`PARTS_WITHIN`].
    #[tokio::test(start_paused = true)]
    async fn a_sender_waits_a_bounded_time_for_its_upload_to_be_given_up() {
        let bytes = Bytes::from(vec![7u8; 5 * 1024]);
        let near = |waited: Duration, bound: Duration| waited >= bound && waited < bound + Duration::from_millis(50);
        let all = async {
            // Its third part refused, and the store never answers the
            // giving up: the sender has its error after its bound.
            let (store, sent) = Sent::over(3);
            sent.silent.store(true, Relaxed);
            let began = tokio::time::Instant::now();
            put_multipart(&store, &store.key("unanswered"), bytes.clone(), 1024, 1).await.unwrap_err();
            assert!(near(began.elapsed(), SENDER_WAITS), "the sender waited {:?}", began.elapsed());
            assert!(!Upload::settled(Duration::from_millis(10)).await, "a giving up the store had not answered was not waited for");
            assert_eq!((sent.counted(), sent.unanswered.load(Relaxed)), ((1, 0, 0), 0));
            tokio::time::sleep(ANSWER_WITHIN).await;
            assert_eq!(sent.unanswered.load(Relaxed), 1, "a giving up with no answer was not let go of");

            // The same where the failure is found as the upload is ended:
            // three parts sent at once, the third refused.
            let (store, sent) = Sent::over(3);
            sent.silent.store(true, Relaxed);
            let began = tokio::time::Instant::now();
            put_multipart(&store, &store.key("unanswered at its end"), bytes.slice(..3 * 1024), 1024, 8).await.unwrap_err();
            assert!(near(began.elapsed(), SENDER_WAITS), "the sender waited {:?} at the upload's end", began.elapsed());
            assert_eq!((sent.counted(), sent.unanswered.load(Relaxed)), ((1, 0, 0), 0));
            tokio::time::sleep(ANSWER_WITHIN).await;
            assert_eq!(sent.unanswered.load(Relaxed), 1);

            // Found so with the other two parts still on their way, in a
            // store that never takes them: the giving up begins at the
            // failure, waits for those parts their bound and no longer,
            // and the sender has its error then; or after its own bound,
            // where the store answers nothing to the giving up either.
            for (silent, bound) in [(false, PARTS_WITHIN), (true, SENDER_WAITS)] {
                let (store, sent) = Sent::over(3);
                sent.slow_ms.store(3_600_000, Relaxed);
                sent.silent.store(silent, Relaxed);
                let began = tokio::time::Instant::now();
                put_multipart(&store, &store.key("refused at its end"), bytes.slice(..3 * 1024), 1024, 8).await.unwrap_err();
                assert!(near(began.elapsed(), bound), "the sender waited {:?} at the end of an upload with parts on their way", began.elapsed());
                assert_eq!(sent.counted(), (1, 0, u64::from(!silent)));
            }

            // In turns, the store pushing back: the upload behind such a
            // sender is held for that sender's bound and no longer.
            let (store, sent) = Sent::over(3);
            sent.silent.store(true, Relaxed);
            let pace = Pace::of(&store);
            pace.pushed.store(1, Relaxed);
            let began = tokio::time::Instant::now();
            let first = {
                let (store, pace, bytes) = (store.clone(), pace.clone(), bytes.clone());
                tokio::spawn(async move { pace.tried(|| async { put_multipart(&store, &store.key("first"), bytes.clone(), 1024, 1).await }).await })
            };
            tokio::time::sleep(Duration::from_millis(1)).await;
            pace.tried(|| async { put_multipart(&store, &store.key("second"), bytes.slice(..2 * 1024), 1024, 1).await }).await.unwrap();
            let held = began.elapsed();
            assert!(held >= SENDER_WAITS && held < SENDER_WAITS + Duration::from_secs(1), "the upload behind it was held {held:?}");
            first.await.unwrap().unwrap_err();
            assert_eq!(sent.counted(), (2, 1, 0));

            // Given up by its sender: when that is done the store has let
            // go of the upload, and not at some time after.
            let (store, sent) = Sent::over(u64::MAX);
            let mut upload = Upload::begin(&store, &store.key("given up"), 1024).await.unwrap();
            upload.put(bytes.slice(..1024));
            upload.abort().await;
            assert_eq!(sent.counted(), (1, 0, 1), "an upload was not given up by the time its sender had given it up");

            // Two given up together, as a merge that has failed gives up
            // its file and its index, into a store that answers neither:
            // their sender waits its bound once, and not once for each.
            let (store, sent) = Sent::over(u64::MAX);
            sent.silent.store(true, Relaxed);
            let mut both = Vec::new();
            for object in ["a file", "its index"] {
                let mut upload = Upload::begin(&store, &store.key(object), 1024).await.unwrap();
                upload.put(bytes.slice(..1024));
                both.push(Some(upload));
            }
            let began = tokio::time::Instant::now();
            Upload::abort_both(both.pop().unwrap(), both.pop().unwrap()).await;
            assert!(near(began.elapsed(), SENDER_WAITS), "two uploads were given up in {:?}", began.elapsed());
            assert_eq!(sent.counted(), (2, 0, 0));
            Upload::abort_both(None, None).await;

            // Parts that never arrive: given up after their bound.
            let (store, sent) = Sent::over(u64::MAX);
            sent.slow_ms.store(3_600_000, Relaxed);
            let mut upload = Upload::begin(&store, &store.key("stalled"), 1024).await.unwrap();
            upload.put(bytes.slice(..2 * 1024));
            let began = tokio::time::Instant::now();
            upload.abort().await;
            assert!(near(began.elapsed(), PARTS_WITHIN), "the giving up waited {:?} for parts", began.elapsed());
            assert_eq!(sent.counted(), (1, 0, 1));
        };
        tokio::time::timeout(Duration::from_secs(3600), all).await.expect("a sender waited for a store that never answers");
    }

    #[test]
    fn a_place_in_a_bucket_is_told_by_its_scheme() {
        let s3: SinkSpec = "s3://bucket/a/b/".parse().unwrap();
        assert!(matches!(&s3, SinkSpec::S3 { bucket, prefix } if bucket == "bucket" && prefix == "a/b"));
        let gcs: SinkSpec = "gs://bucket/a/b/".parse().unwrap();
        assert!(matches!(&gcs, SinkSpec::Gcs { bucket, prefix } if bucket == "bucket" && prefix == "a/b"));
        assert!(matches!("gs://bucket".parse::<SinkSpec>().unwrap(), SinkSpec::Gcs { bucket, prefix } if bucket == "bucket" && prefix.is_empty()));
        assert!(matches!(gcs.child("acme/logs"), SinkSpec::Gcs { bucket, prefix } if bucket == "bucket" && prefix == "a/b/acme/logs"));
        assert!(matches!(s3.child("acme/logs"), SinkSpec::S3 { bucket, prefix } if bucket == "bucket" && prefix == "a/b/acme/logs"));
        for wrong in ["gs://", "gs:///a", "s3://", "gcs://bucket/a", "bucket/a"] {
            assert!(wrong.parse::<SinkSpec>().is_err(), "{wrong}");
        }
    }

    /// A client for a bucket of Google Cloud Storage is built without a
    /// request made: whose requests they are is asked when the first is
    /// sent. A bearer token stands for the credentials here, so that the
    /// test reads no file of the machine it runs on.
    #[test]
    fn a_table_in_google_cloud_storage_is_opened_by_its_place() {
        let spec: SinkSpec = "gs://bucket/runs/t1".parse().unwrap();
        let given: object_store::gcp::GcpCredentialProvider =
            Arc::new(object_store::StaticCredentialProvider::new(object_store::gcp::GcpCredential { bearer: "none".to_string() }));
        GOOGLE_CREDENTIALS.lock().unwrap().get_or_insert(given);
        let store = Store::open(&spec, "us-west-2").unwrap().unwrap();
        assert_eq!(store.url, "gs://bucket/runs/t1");
        assert_eq!(store.key("metadata/v1.metadata.json").as_ref(), "runs/t1/metadata/v1.metadata.json");
        assert_eq!(store.url_for("data/a.parquet"), "gs://bucket/runs/t1/data/a.parquet");
        assert!(store.store.to_string().contains("bucket"), "{}", store.store);
        assert!(store.again.is_some());
    }

    /// A name that every commit writes again is written as any object is,
    /// where the store has no say about how often.
    #[tokio::test]
    async fn a_name_written_again_is_written_where_the_store_does_not_mind() {
        let dir = std::env::temp_dir().join(format!("siglake-rewrite-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let store = Store::open(&SinkSpec::Local(dir.clone()), "us-west-2").unwrap().unwrap();
        assert!(store.again.is_none());
        let key = store.key("metadata/version-hint.text");
        write(&store, &key, 2).await.unwrap();
        // As any object is: what is asked last is what is there, whatever it says.
        write(&store, &key, 1).await.unwrap();
        assert_eq!(std::fs::read(dir.join("metadata/version-hint.text")).unwrap(), b"1");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// What a store is told to do with the next write it is sent.
    #[derive(Clone, Copy, Debug)]
    enum Next {
        /// Refuse it for there being too many, as Google Cloud Storage does.
        TooMany,
        /// Refuse it some other way.
        Fail,
        /// Take it so much later, whether or not its sender still waits.
        Late(Duration),
    }

    /// A store that counts the writes and the reads it is sent, and does
    /// with the next writes what it was told.
    #[derive(Debug)]
    pub(super) struct Told {
        inner: Arc<dyn ObjectStore>,
        puts: AtomicU64,
        /// Reads, whether of a name's head or of its bytes; and those of its bytes.
        gets: AtomicU64,
        bodies: AtomicU64,
        deletes: AtomicU64,
        next: Mutex<std::collections::VecDeque<Next>>,
        /// Every write is refused for there being too many.
        pub(super) never: std::sync::atomic::AtomicBool,
        /// How many milliseconds a read takes.
        pub(super) get_ms: AtomicU64,
        /// How many of the next reads fail.
        get_fails: AtomicU64,
        /// After each of the next reads, as many as these, another
        /// program's writing of that version has landed before whatever
        /// is sent next.
        rivals: Mutex<std::collections::VecDeque<u64>>,
        /// Those writings say that their version has no list, and are of
        /// this table.
        rivals_have_none: Mutex<Option<uuid::Uuid>>,
        /// A read waits until more waits for the writes put off have begun
        /// than this many ([`WAITS`]): none, where it is the most there can be.
        pub(super) held_from: AtomicU64,
    }

    impl std::fmt::Display for Told {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "told({})", self.inner)
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for Told {
        async fn put_opts(&self, location: &StorePath, payload: PutPayload, opts: object_store::PutOptions) -> object_store::Result<object_store::PutResult> {
            self.puts.fetch_add(1, Relaxed);
            let next = self.next.lock().unwrap().pop_front();
            let too_many = || object_store::Error::Generic { store: "told", source: format!("Server returned non-2xx status code: 429 Too Many Requests: {location}").into() };
            if self.never.load(Relaxed) {
                return Err(too_many());
            }
            match next {
                Some(Next::TooMany) => Err(too_many()),
                Some(Next::Fail) => Err(object_store::Error::Generic { store: "told", source: "Server returned non-2xx status code: 503 Service Unavailable".into() }),
                Some(Next::Late(by)) => {
                    // A task of its own: the write lands though its sender has given it up.
                    let (inner, location) = (self.inner.clone(), location.clone());
                    let late = tokio::spawn(async move {
                        tokio::time::sleep(by).await;
                        inner.put_opts(&location, payload, opts).await
                    });
                    late.await.expect("a late write")
                }
                None => self.inner.put_opts(location, payload, opts).await,
            }
        }

        async fn put_multipart_opts(&self, location: &StorePath, opts: object_store::PutMultipartOptions) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(&self, location: &StorePath, options: object_store::GetOptions) -> object_store::Result<object_store::GetResult> {
            self.gets.fetch_add(1, Relaxed);
            if !options.head {
                self.bodies.fetch_add(1, Relaxed);
            }
            match self.get_ms.load(Relaxed) {
                0 => {}
                ms => tokio::time::sleep(Duration::from_millis(ms)).await,
            }
            let from = self.held_from.load(Relaxed);
            while from != u64::MAX && WAITS.0.load(Relaxed) <= from {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            if self.get_fails.try_update(Relaxed, Relaxed, |fails| fails.checked_sub(1)).is_ok() {
                return Err(object_store::Error::Generic { store: "told", source: "Server returned non-2xx status code: 503 Service Unavailable".into() });
            }
            let read = self.inner.get_opts(location, options).await;
            let rival = self.rivals.lock().unwrap().pop_front();
            if let Some(version) = rival {
                let none = *self.rivals_have_none.lock().unwrap();
                let (body, says) = match none {
                    Some(table) => (Bytes::new(), put_options(PutMode::Overwrite, &Version { of: version, table: Some(table), read: number, has }, true)),
                    None => (Bytes::from(version.to_string()), put_options(PutMode::Overwrite, &Version { of: version, table: None, read: number, has }, false)),
                };
                self.inner.put_opts(location, PutPayload::from(body), says).await?;
            }
            read
        }

        fn delete_stream(&self, locations: futures_util::stream::BoxStream<'static, object_store::Result<StorePath>>) -> futures_util::stream::BoxStream<'static, object_store::Result<StorePath>> {
            self.deletes.fetch_add(1, Relaxed);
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

    /// A store of this process's memory, which keeps to a write's condition
    /// as Google Cloud Storage does.
    fn memory() -> Arc<dyn ObjectStore> {
        Arc::new(object_store::memory::InMemory::new())
    }

    pub(super) fn told(over: &Arc<dyn ObjectStore>) -> Arc<Told> {
        Arc::new(Told { inner: over.clone(), puts: AtomicU64::new(0), gets: AtomicU64::new(0), bodies: AtomicU64::new(0), deletes: AtomicU64::new(0), next: Mutex::new(Default::default()), never: Default::default(), get_ms: AtomicU64::new(0), get_fails: AtomicU64::new(0), rivals: Mutex::new(Default::default()), rivals_have_none: Mutex::new(None), held_from: AtomicU64::new(u64::MAX) })
    }

    /// A handle on the table in the store under `by` that writes such
    /// names as Google Cloud Storage's are written, as a program of its
    /// own would: what it knows of a name no other handle knows.
    fn handle(by: &Arc<Told>) -> Store {
        Store::putting_off(by.clone())
    }

    /// The same where such writes are waited for.
    fn waiting_handle(by: &Arc<Told>) -> Store {
        Store { again: Some(Rewrites::waited_for(by.clone()).shared()), ..handle(by) }
    }

    fn hint() -> StorePath {
        StorePath::from("metadata/version-hint.text")
    }

    /// The version a hint is of.
    fn number(bytes: &[u8]) -> Option<u64> {
        std::str::from_utf8(bytes).ok()?.trim().parse().ok()
    }

    /// A table that has every version asked about, and one that has none.
    fn has(_: Store, _: u64) -> BoxFuture<'static, Result<bool>> {
        Box::pin(async { Ok(true) })
    }

    fn has_not(_: Store, _: u64) -> BoxFuture<'static, Result<bool>> {
        Box::pin(async { Ok(false) })
    }

    /// Write the hint of `version`.
    async fn write(store: &Store, key: &StorePath, version: u64) -> object_store::Result<()> {
        store.rewrite(key, Bytes::from(version.to_string()), Version { of: version, table: None, read: number, has }).await
    }

    /// The version the hint in `over` is of.
    async fn held(over: &Arc<dyn ObjectStore>, key: &StorePath) -> Option<u64> {
        match over.get(key).await {
            Ok(got) => number(&got.bytes().await.unwrap()),
            Err(_) => None,
        }
    }

    /// Long enough after a write of a name for the next to be sent at once.
    async fn apart() {
        tokio::time::sleep(REWRITES_APART + Duration::from_millis(30)).await;
    }

    /// A handle's first write of a name reads it and then writes it; every
    /// write after is one request, as any object's is, and of writes asked
    /// for too soon only the newest is sent.
    #[tokio::test(start_paused = true)]
    async fn a_single_writer_sends_one_request_a_write() {
        let _one = one_at_a_time().lock().await;
        let over = memory();
        let by = told(&over);
        let (store, key) = (handle(&by), hint());
        write(&store, &key, 1).await.unwrap();
        rewrites_settled().await;
        assert_eq!(held(&over, &key).await, Some(1));
        // Read, found not to be there, and made.
        assert_eq!((by.gets.load(Relaxed), by.puts.load(Relaxed)), (1, 1));
        for version in 2..=6 {
            apart().await;
            write(&store, &key, version).await.unwrap();
            // Sent at once, and there when the caller has its answer.
            assert_eq!(held(&over, &key).await, Some(version));
            assert_eq!((by.gets.load(Relaxed), by.puts.load(Relaxed)), (1, version));
        }
        // Three too soon after it: one request for the three.
        for version in 7..=9 {
            write(&store, &key, version).await.unwrap();
        }
        assert_eq!(held(&over, &key).await, Some(6));
        rewrites_settled().await;
        assert_eq!(held(&over, &key).await, Some(9));
        assert_eq!((by.gets.load(Relaxed), by.puts.load(Relaxed)), (1, 7));
        // A program started on the table as it is: a read and a write, then a write each.
        let again = told(&over);
        let store = handle(&again);
        apart().await;
        write(&store, &key, 10).await.unwrap();
        rewrites_settled().await;
        apart().await;
        write(&store, &key, 11).await.unwrap();
        assert_eq!(held(&over, &key).await, Some(11));
        assert_eq!((again.gets.load(Relaxed), again.puts.load(Relaxed)), (1, 2));
    }

    /// A write of such a name that the store does not take is not waited
    /// for, and is there a little later: the last one asked for.
    #[tokio::test(start_paused = true)]
    async fn a_name_the_store_would_not_write_is_written_a_little_later() {
        let _one = one_at_a_time().lock().await;
        let over = memory();
        let by = told(&over);
        let (store, key) = (handle(&by), hint());
        write(&store, &key, 1).await.unwrap();
        rewrites_settled().await;
        apart().await;
        let before = rewrites_counted();
        // Not for there being too many: the caller is told.
        by.next.lock().unwrap().push_back(Next::Fail);
        assert!(write(&store, &key, 2).await.is_err());
        // The next comes too soon to be sent, and waits in the first one's place.
        write(&store, &key, 3).await.unwrap();
        assert_eq!(held(&over, &key).await, Some(1));
        rewrites_settled().await;
        assert_eq!(held(&over, &key).await, Some(3));
        let counted = rewrites_counted();
        assert_eq!((counted.put_off - before.put_off, counted.given_up - before.given_up), (2, 0));
    }

    /// Two writes of such a name are kept apart, the store taking both: the
    /// first is there at once, the second a little later.
    #[tokio::test(start_paused = true)]
    async fn two_writes_of_a_name_are_kept_apart() {
        let _one = one_at_a_time().lock().await;
        let over = memory();
        let by = told(&over);
        let (store, key) = (handle(&by), hint());
        write(&store, &key, 1).await.unwrap();
        rewrites_settled().await;
        apart().await;
        let before = rewrites_put_off();
        write(&store, &key, 2).await.unwrap();
        write(&store, &key, 3).await.unwrap();
        assert_eq!(held(&over, &key).await, Some(2));
        assert_eq!(rewrites_put_off() - before, 1);
        rewrites_settled().await;
        assert_eq!(held(&over, &key).await, Some(3));
        // Long enough after, the next is sent at once again.
        apart().await;
        write(&store, &key, 4).await.unwrap();
        assert_eq!(held(&over, &key).await, Some(4));
        assert_eq!(rewrites_put_off() - before, 1);
    }

    /// A write put off that is slow on its way does not land over a newer
    /// one of the same handle: the newer waits for it, and is what the name
    /// holds in the end.
    #[tokio::test(start_paused = true)]
    async fn a_slow_write_put_off_does_not_land_over_a_newer_one() {
        let _one = one_at_a_time().lock().await;
        let over = memory();
        let by = told(&over);
        let (store, key) = (handle(&by), hint());
        write(&store, &key, 1).await.unwrap();
        rewrites_settled().await;
        apart().await;
        // Sent at once, the store does not take the second; sent again,
        // it takes 0.4 s over it.
        by.next.lock().unwrap().extend([Next::Fail, Next::Late(Duration::from_millis(400))]);
        assert!(write(&store, &key, 2).await.is_err());
        // While the second is on its way, slowly, and the store would take
        // the third at once.
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(held(&over, &key).await, Some(1));
        write(&store, &key, 3).await.unwrap();
        assert_eq!(held(&over, &key).await, Some(1));
        rewrites_settled().await;
        assert_eq!(held(&over, &key).await, Some(3));
    }

    /// Two programs write one table. A write of the one that is a long
    /// time on its way, given up by the commit that sent it, lands after a
    /// newer write of the other: the store refuses it, and the name keeps
    /// the newer.
    #[tokio::test(start_paused = true)]
    async fn a_late_write_does_not_land_over_anothers_newer_one() {
        let _one = one_at_a_time().lock().await;
        let over = memory();
        let (by_one, by_other) = (told(&over), told(&over));
        let (one, other, key) = (handle(&by_one), handle(&by_other), hint());
        write(&one, &key, 86).await.unwrap();
        rewrites_settled().await;
        apart().await;
        let before = rewrites_counted();
        by_one.next.lock().unwrap().push_back(Next::Late(Duration::from_millis(400)));
        let late = {
            let (one, key) = (one.clone(), key.clone());
            tokio::spawn(async move { write(&one, &key, 87).await })
        };
        tokio::time::sleep(Duration::from_millis(30)).await;
        write(&other, &key, 88).await.unwrap();
        // Until the late one has arrived.
        tokio::time::sleep(Duration::from_millis(700)).await;
        late.await.unwrap().unwrap();
        rewrites_settled().await;
        assert_eq!(held(&over, &key).await, Some(88));
        // The one's commit did not wait for it, and its task found the name holding a later version.
        let counted = rewrites_counted();
        assert_eq!((counted.late - before.late, counted.skipped - before.skipped), (1, 1));
    }

    /// The other order: the one's write is put off, coming too soon after
    /// its last, and the other's newer one is there before it is sent. The
    /// store refuses it for what the other wrote, the one reads the name,
    /// and leaves it.
    #[tokio::test(start_paused = true)]
    async fn a_write_put_off_does_not_land_over_anothers_newer_one() {
        let _one = one_at_a_time().lock().await;
        let over = memory();
        let (by_one, by_other) = (told(&over), told(&over));
        let (one, other, key) = (handle(&by_one), handle(&by_other), hint());
        write(&one, &key, 1).await.unwrap();
        rewrites_settled().await;
        let before = rewrites_counted();
        write(&one, &key, 2).await.unwrap();
        write(&other, &key, 3).await.unwrap();
        rewrites_settled().await;
        assert_eq!(held(&over, &key).await, Some(3));
        let counted = rewrites_counted();
        assert_eq!((counted.refused_for_anothers - before.refused_for_anothers, counted.skipped - before.skipped), (1, 1));
        // Having met another's write, the one reads the name before it writes: an older writing is not sent at all,
        apart().await;
        let puts = by_one.puts.load(Relaxed);
        write(&one, &key, 2).await.unwrap();
        rewrites_settled().await;
        assert_eq!((held(&over, &key).await, by_one.puts.load(Relaxed) - puts), (Some(3), 0));
        // and a newer one is written over what it read.
        write(&one, &key, 4).await.unwrap();
        rewrites_settled().await;
        assert_eq!((held(&over, &key).await, by_one.puts.load(Relaxed) - puts), (Some(4), 1));
    }

    /// A write put off that the store refuses for there being too many is
    /// owed: it is sent again when the name's time has come, and lands.
    #[tokio::test(start_paused = true)]
    async fn a_write_refused_for_too_many_is_sent_again() {
        let _one = one_at_a_time().lock().await;
        let over = memory();
        let by = told(&over);
        let (store, key) = (handle(&by), hint());
        write(&store, &key, 1).await.unwrap();
        rewrites_settled().await;
        let before = rewrites_counted();
        // Too soon after the first, the second is put off; and refused when it is sent.
        by.next.lock().unwrap().push_back(Next::TooMany);
        write(&store, &key, 2).await.unwrap();
        rewrites_settled().await;
        assert_eq!(held(&over, &key).await, Some(2));
        let counted = rewrites_counted();
        assert_eq!((counted.refused_for_too_many - before.refused_for_too_many, counted.sent_again - before.sent_again, counted.given_up - before.given_up), (1, 1, 0));
    }

    /// One that the store takes no send of is given up after a time, and
    /// counted; the next commit's is sent as any is.
    #[tokio::test(start_paused = true)]
    async fn a_write_the_store_never_takes_is_given_up_and_counted() {
        let _one = one_at_a_time().lock().await;
        let over = memory();
        let by = told(&over);
        let (store, key) = (handle(&by), hint());
        write(&store, &key, 1).await.unwrap();
        rewrites_settled().await;
        let before = rewrites_counted();
        by.never.store(true, Relaxed);
        let began = Moment::now();
        write(&store, &key, 2).await.unwrap();
        // Until its task is done with it.
        while store.again.as_ref().unwrap().tasks.load(Relaxed) > 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        // For as long as one is owed, counted from the first send that failed, and by a turn of the pace more at the most.
        assert!(began.elapsed() >= REWRITE_OWED_FOR && began.elapsed() <= REWRITE_OWED_FOR + 3 * REWRITES_APART, "{:?}", began.elapsed());
        assert_eq!(held(&over, &key).await, Some(1));
        let counted = rewrites_counted();
        assert_eq!(counted.given_up - before.given_up, 1);
        // Sent again at the pace for as long as it was owed, and no oftener.
        let (again, most) = (counted.sent_again - before.sent_again, (REWRITE_OWED_FOR.as_millis() / REWRITES_APART.as_millis()) as u64);
        assert!(again >= most - 2 && again <= most, "{again} of {most}");
        by.never.store(false, Relaxed);
        write(&store, &key, 3).await.unwrap();
        rewrites_settled().await;
        assert_eq!(held(&over, &key).await, Some(3));
        assert_eq!(rewrites_counted().given_up - before.given_up, 1);
    }

    /// A name the store takes no write of while commits keep coming: each
    /// commit asks for a later version, and that the name is behind is said
    /// and counted all the same, once for each time as long as a write is
    /// owed, not once a version and not never. The newest asked is tried
    /// meanwhile, at the pace.
    #[tokio::test(start_paused = true)]
    async fn a_name_that_takes_no_write_is_said_to_be_behind_though_commits_keep_coming() {
        let _one = one_at_a_time().lock().await;
        let over = memory();
        let by = told(&over);
        let (store, key) = (handle(&by), hint());
        write(&store, &key, 1).await.unwrap();
        rewrites_settled().await;
        let before = (rewrites_counted(), by.puts.load(Relaxed));
        by.never.store(true, Relaxed);
        let began = Moment::now();
        // A commit every 100 ms, for three and a half times as long as a write is owed.
        let mut version = 1;
        while began.elapsed() < REWRITE_OWED_FOR * 7 / 2 {
            version += 1;
            write(&store, &key, version).await.unwrap();
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let given_up = rewrites_counted().given_up - before.0.given_up;
        assert!((2..=3).contains(&given_up), "{given_up}");
        let puts = by.puts.load(Relaxed) - before.1;
        let most = (began.elapsed().as_millis() / REWRITES_APART.as_millis()) as u64 + 1;
        assert!(puts >= most / 2 && puts <= most, "{puts} of {most}");
        assert_eq!(held(&over, &key).await, Some(1));
        // The store takes writes again: the next commit's is there, and nothing more is said.
        by.never.store(false, Relaxed);
        version += 1;
        write(&store, &key, version).await.unwrap();
        rewrites_settled().await;
        assert_eq!(held(&over, &key).await, Some(version));
        assert_eq!(rewrites_counted().given_up - before.0.given_up, given_up);
    }

    /// A commit does not wait for a write of such a name that the store is
    /// slow to answer: the task has it from then, and the slow request,
    /// landing later, changes nothing.
    #[tokio::test(start_paused = true)]
    async fn a_commit_does_not_wait_for_a_slow_write() {
        let _one = one_at_a_time().lock().await;
        let over = memory();
        let by = told(&over);
        let (store, key) = (handle(&by), hint());
        write(&store, &key, 1).await.unwrap();
        rewrites_settled().await;
        apart().await;
        let before = rewrites_counted();
        by.next.lock().unwrap().push_back(Next::Late(Duration::from_millis(600)));
        let began = Moment::now();
        write(&store, &key, 2).await.unwrap();
        assert!(began.elapsed() < Duration::from_millis(300), "{:?}", began.elapsed());
        rewrites_settled().await;
        assert_eq!(held(&over, &key).await, Some(2));
        assert!(began.elapsed() < Duration::from_millis(600), "{:?}", began.elapsed());
        apart().await;
        write(&store, &key, 3).await.unwrap();
        rewrites_settled().await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        // The slow one has landed by now, and was refused.
        assert_eq!(held(&over, &key).await, Some(3));
        assert_eq!(rewrites_counted().late - before.late, 1);
    }

    /// A name found holding a later version is left where the table has
    /// that version, and written over where it has not: it was left there
    /// by a table that is gone.
    #[tokio::test(start_paused = true)]
    async fn a_name_left_by_a_table_that_is_gone_is_written_over() {
        let _one = one_at_a_time().lock().await;
        let over = memory();
        let key = hint();
        over.put(&key, PutPayload::from(Bytes::from_static(b"500"))).await.unwrap();
        let store = handle(&told(&over));
        write(&store, &key, 1).await.unwrap();
        rewrites_settled().await;
        assert_eq!(held(&over, &key).await, Some(500));
        let store = handle(&told(&over));
        store.rewrite(&key, Bytes::from_static(b"1"), Version { of: 1, table: None, read: number, has: has_not }).await.unwrap();
        rewrites_settled().await;
        assert_eq!(held(&over, &key).await, Some(1));
        // One that says nothing a version can be read from is written over too.
        over.put(&key, PutPayload::from(Bytes::from_static(b"not a number"))).await.unwrap();
        let store = handle(&told(&over));
        write(&store, &key, 2).await.unwrap();
        rewrites_settled().await;
        assert_eq!(held(&over, &key).await, Some(2));
    }

    /// Writes that are waited for keep to the same condition: an older one
    /// is not written over a newer one of another program, and one that the
    /// store refuses for another's is sent again over what is there.
    #[tokio::test(start_paused = true)]
    async fn a_write_waited_for_keeps_to_the_same_condition() {
        let _one = one_at_a_time().lock().await;
        let over = memory();
        let (by_one, by_other) = (told(&over), told(&over));
        let (one, other, key) = (waiting_handle(&by_one), waiting_handle(&by_other), hint());
        let before = rewrites_counted();
        write(&other, &key, 88).await.unwrap();
        write(&one, &key, 87).await.unwrap();
        assert_eq!(held(&over, &key).await, Some(88));
        write(&one, &key, 89).await.unwrap();
        assert_eq!(held(&over, &key).await, Some(89));
        // The other last saw its own 88 there.
        write(&other, &key, 90).await.unwrap();
        assert_eq!(held(&over, &key).await, Some(90));
        let counted = rewrites_counted();
        assert_eq!((counted.put_off - before.put_off, counted.skipped - before.skipped, counted.refused_for_anothers - before.refused_for_anothers), (0, 1, 1));
    }

    /// A program that does one thing and ends. Its first write of a name
    /// is put off, to a task: a runtime let go when the work is done takes
    /// the task with it and the name is left as it was, which is said and
    /// counted; ended as such programs are, the name is written first.
    #[test]
    fn a_program_that_ends_has_sent_what_it_put_off() {
        let _one = one_at_a_time().blocking_lock();
        let paused = || tokio::runtime::Builder::new_current_thread().enable_all().start_paused(true).build().unwrap();
        let (over, key) = (memory(), hint());
        let before = rewrites_counted();
        let by = told(&over);
        by.get_ms.store(30, Relaxed);
        let store = handle(&by);
        let runtime = paused();
        runtime.block_on(async { write(&store, &key, 1).await.unwrap() });
        drop(runtime);
        assert_eq!(paused().block_on(held(&over, &key)), None);
        assert_eq!(rewrites_counted().left - before.left, 1);
        let by = told(&over);
        by.get_ms.store(30, Relaxed);
        let store = handle(&by);
        one_shot_on(&paused(), async { write(&store, &key, 1).await.unwrap() });
        assert_eq!(paused().block_on(held(&over, &key)), Some(1));
        assert_eq!(rewrites_counted().left - before.left, 1);
    }

    /// What a table says when it is asked whether it has a version: yes
    /// (0), an error (1), or nothing for an hour (2). The tests go one at a
    /// time.
    static TABLE_SAYS: AtomicU64 = AtomicU64::new(0);

    fn has_as_told(_: Store, _: u64) -> BoxFuture<'static, Result<bool>> {
        Box::pin(async {
            match TABLE_SAYS.load(Relaxed) {
                0 => Ok(true),
                1 => Err(anyhow::anyhow!("the table could not be asked")),
                _ => {
                    tokio::time::sleep(Duration::from_secs(3600)).await;
                    Ok(true)
                }
            }
        })
    }

    /// Until `store` has no task left sending a write that was put off.
    async fn sent(store: &Store) {
        while store.again.as_ref().unwrap().tasks.load(Relaxed) > 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// A read of the name that fails, or that the store does not answer in
    /// time, leaves the write owed: it is sent again at the pace, and is
    /// there when the store answers.
    #[tokio::test(start_paused = true)]
    async fn a_read_that_fails_or_is_not_answered_leaves_the_write_owed() {
        let _one = one_at_a_time().lock().await;
        let over = memory();
        let by = told(&over);
        let (store, key) = (handle(&by), hint());
        let before = rewrites_counted();
        // A handle's first write of a name begins with a read: it fails twice.
        by.get_fails.store(2, Relaxed);
        write(&store, &key, 1).await.unwrap();
        let began = Moment::now();
        sent(&store).await;
        assert_eq!((held(&over, &key).await, by.gets.load(Relaxed), by.puts.load(Relaxed)), (Some(1), 3, 1));
        assert!(began.elapsed() >= 2 * REWRITES_APART && began.elapsed() < 3 * REWRITES_APART, "{:?}", began.elapsed());
        assert_eq!(rewrites_counted().sent_again - before.sent_again, 2);
        // Another's writing is met, so the next begins with a read: which is not answered within an answer's time.
        over.put(&key, PutPayload::from(Bytes::from_static(b"2"))).await.unwrap();
        apart().await;
        write(&store, &key, 3).await.unwrap();
        rewrites_settled().await;
        by.get_ms.store(3 * REWRITE_ANSWER.as_millis() as u64, Relaxed);
        apart().await;
        write(&store, &key, 4).await.unwrap();
        tokio::time::sleep(REWRITE_ANSWER + REWRITES_APART / 2).await;
        assert_eq!(held(&over, &key).await, Some(3));
        by.get_ms.store(0, Relaxed);
        sent(&store).await;
        assert_eq!((held(&over, &key).await, rewrites_counted().given_up - before.given_up), (Some(4), 0));
    }

    /// The table cannot be asked whether it has the later version a name
    /// was found holding, or does not answer: the write is owed, and is
    /// done with when the table says.
    #[tokio::test(start_paused = true)]
    async fn the_table_not_saying_whether_it_has_a_version_leaves_the_write_owed() {
        let _one = one_at_a_time().lock().await;
        let over = memory();
        let key = hint();
        // A later version there, that does not say whose it is.
        over.put(&key, PutPayload::from(Bytes::from_static(b"9"))).await.unwrap();
        for says in [1, 2] {
            let by = told(&over);
            let store = handle(&by);
            let before = rewrites_counted();
            TABLE_SAYS.store(says, Relaxed);
            store.rewrite(&key, Bytes::from_static(b"1"), Version { of: 1, table: None, read: number, has: has_as_told }).await.unwrap();
            tokio::time::sleep(REWRITE_ANSWER + 2 * REWRITES_APART).await;
            let counted = rewrites_counted();
            assert!(counted.asked_of_the_table - before.asked_of_the_table >= 1 && counted.skipped == before.skipped, "{says}");
            assert_eq!((held(&over, &key).await, by.puts.load(Relaxed), store.again.as_ref().unwrap().tasks.load(Relaxed)), (Some(9), 0, 1), "{says}");
            TABLE_SAYS.store(0, Relaxed);
            // What was asked of the table and not answered is not waited for past its time.
            tokio::time::timeout(REWRITE_ANSWER + REWRITE_OWED_FOR, sent(&store)).await.unwrap();
            assert_eq!((held(&over, &key).await, by.puts.load(Relaxed), rewrites_counted().skipped - before.skipped), (Some(9), 0, 1), "{says}");
        }
    }

    /// A write sent at once, over this handle's own last, that another
    /// program's write came before: the store refuses it, which is no
    /// failure, and the task sends it over what is there.
    #[tokio::test(start_paused = true)]
    async fn a_write_sent_at_once_that_anothers_came_before_is_sent_over_it() {
        let _one = one_at_a_time().lock().await;
        let over = memory();
        let (by_one, by_other) = (told(&over), told(&over));
        let (one, other, key) = (handle(&by_one), handle(&by_other), hint());
        write(&one, &key, 1).await.unwrap();
        rewrites_settled().await;
        write(&other, &key, 2).await.unwrap();
        rewrites_settled().await;
        apart().await;
        let before = rewrites_counted();
        write(&one, &key, 3).await.unwrap();
        // Refused, and with the task: not there yet.
        let counted = rewrites_counted();
        assert_eq!((held(&over, &key).await, counted.refused_for_anothers - before.refused_for_anothers, counted.put_off - before.put_off), (Some(2), 1, 1));
        rewrites_settled().await;
        let counted = rewrites_counted();
        assert_eq!((held(&over, &key).await, by_one.puts.load(Relaxed)), (Some(3), 3));
        // No send of it had failed: it was not sent again, and nothing is behind.
        assert_eq!((counted.sent_again - before.sent_again, counted.given_up - before.given_up), (0, 0));
    }

    /// Another program's write comes between the read and the write, twice
    /// in one go: the go has failed, the write is owed, and it is sent
    /// again at the pace, over what is there then.
    #[tokio::test(start_paused = true)]
    async fn a_write_refused_twice_in_one_go_is_owed_and_sent_again() {
        let _one = one_at_a_time().lock().await;
        let over = memory();
        let by = told(&over);
        let (store, key) = (handle(&by), hint());
        let before = rewrites_counted();
        by.rivals.lock().unwrap().extend([10, 11]);
        write(&store, &key, 50).await.unwrap();
        sent(&store).await;
        let counted = rewrites_counted();
        assert_eq!(held(&over, &key).await, Some(50));
        assert_eq!((counted.refused_for_anothers - before.refused_for_anothers, counted.sent_again - before.sent_again), (2, 1));
        // Three reads and three writes, the last of each a turn of the pace after.
        assert_eq!((by.gets.load(Relaxed), by.puts.load(Relaxed)), (3, 3));
        // And where what is there after the second is later, it is left: one write refused at once, and one by the task.
        let anothers_writing = put_options(PutMode::Overwrite, &Version { of: 52, table: None, read: number, has }, false);
        over.put_opts(&key, PutPayload::from(Bytes::from_static(b"52")), anothers_writing).await.unwrap();
        by.rivals.lock().unwrap().extend([60, 61]);
        apart().await;
        write(&store, &key, 55).await.unwrap();
        sent(&store).await;
        assert_eq!((held(&over, &key).await, by.puts.load(Relaxed)), (Some(61), 5));
    }

    /// Two programs make a name that is not there, at once: the store takes
    /// one, and the other writes over it or leaves it, by its version.
    #[tokio::test(start_paused = true)]
    async fn two_programs_that_make_a_name_at_once() {
        let _one = one_at_a_time().lock().await;
        for (first, second, left) in [(1, 2, 2), (2, 1, 2)] {
            let over = memory();
            let (by_one, by_other) = (told(&over), told(&over));
            // Each has read the name, and found nothing, before the write of either lands: the one's first.
            by_one.next.lock().unwrap().push_back(Next::Late(Duration::from_millis(20)));
            by_other.next.lock().unwrap().push_back(Next::Late(Duration::from_millis(25)));
            let (one, other, key) = (handle(&by_one), handle(&by_other), hint());
            let before = rewrites_counted();
            write(&one, &key, first).await.unwrap();
            write(&other, &key, second).await.unwrap();
            rewrites_settled().await;
            assert_eq!(held(&over, &key).await, Some(left));
            let counted = rewrites_counted();
            assert_eq!(counted.refused_for_anothers - before.refused_for_anothers, 1);
            assert_eq!((by_one.puts.load(Relaxed), by_other.puts.load(Relaxed)), (1, if second > first { 2 } else { 1 }));
        }
    }

    /// A name deleted from under a handle that knew its own writing to be
    /// there is made again by the next write.
    #[tokio::test(start_paused = true)]
    async fn a_name_deleted_under_a_handle_is_made_again() {
        let _one = one_at_a_time().lock().await;
        let over = memory();
        let by = told(&over);
        let (store, key) = (handle(&by), hint());
        write(&store, &key, 1).await.unwrap();
        rewrites_settled().await;
        over.delete(&key).await.unwrap();
        apart().await;
        let before = rewrites_counted();
        write(&store, &key, 2).await.unwrap();
        rewrites_settled().await;
        assert_eq!((held(&over, &key).await, rewrites_counted().refused_for_anothers - before.refused_for_anothers), (Some(2), 1));
        // Its own again: the next is one request.
        apart().await;
        let requests = (by.gets.load(Relaxed), by.puts.load(Relaxed));
        write(&store, &key, 3).await.unwrap();
        assert_eq!((held(&over, &key).await, by.gets.load(Relaxed), by.puts.load(Relaxed)), (Some(3), requests.0, requests.1 + 1));
    }

    /// A write that its commit gave up waiting for, and that lands before
    /// the task looks: the name holds this handle's own writing, and the
    /// writes after it are one request each, as before.
    #[tokio::test(start_paused = true)]
    async fn a_write_given_up_by_its_commit_that_lands_is_the_handles_own() {
        let _one = one_at_a_time().lock().await;
        let over = memory();
        let by = told(&over);
        let (store, key) = (handle(&by), hint());
        write(&store, &key, 1).await.unwrap();
        rewrites_settled().await;
        apart().await;
        let before = (rewrites_counted(), by.gets.load(Relaxed), by.puts.load(Relaxed));
        // It lands 20 ms after the commit stopped waiting, long before the name's next time.
        by.next.lock().unwrap().push_back(Next::Late(REWRITE_AT_ONCE + Duration::from_millis(20)));
        write(&store, &key, 2).await.unwrap();
        assert_eq!(held(&over, &key).await, Some(1));
        rewrites_settled().await;
        // One read told the task so, and nothing was written again.
        let counted = rewrites_counted();
        assert_eq!((held(&over, &key).await, by.gets.load(Relaxed) - before.1, by.puts.load(Relaxed) - before.2), (Some(2), 1, 1));
        assert_eq!((counted.late - before.0.late, counted.skipped - before.0.skipped), (1, 1));
        for version in 3..=5 {
            apart().await;
            write(&store, &key, version).await.unwrap();
            assert_eq!(held(&over, &key).await, Some(version));
        }
        assert_eq!((by.gets.load(Relaxed) - before.1, by.puts.load(Relaxed) - before.2), (1, 4));
    }

    /// Three programs write one table, their writes of the name asked for
    /// in the order of their commits and in others, at every pace. Read as
    /// often as every five milliseconds, the name never goes from a version
    /// to an earlier one, and when they have done it says the newest.
    #[tokio::test(start_paused = true)]
    async fn three_programs_never_take_a_name_back() {
        let _one = one_at_a_time().lock().await;
        let over = memory();
        let (key, table) = (hint(), uuid::Uuid::now_v7());
        let bys: Vec<Arc<Told>> = (0..3).map(|_| told(&over)).collect();
        let stores: Vec<Store> = bys.iter().map(handle).collect();
        let watch = {
            let (over, key) = (over.clone(), key.clone());
            tokio::spawn(async move {
                let (mut newest, mut readings) = (0, 0u64);
                loop {
                    if let Some(version) = held(&over, &key).await {
                        assert!(version >= newest, "{version} after {newest}, at reading {readings}");
                        newest = version;
                    }
                    readings += 1;
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
        };
        let mut version = 0;
        for round in 0..120u64 {
            // A read takes each a different while, so that reads and writes of the three fall between one another.
            for (by, ms) in bys.iter().zip([3 + round % 7, 1 + round % 11, 5 + round % 3]) {
                by.get_ms.store(ms, Relaxed);
            }
            // Three versions, one committed by each; their names asked for in this order.
            let order = [[0, 1, 2], [2, 1, 0], [1, 2, 0], [2, 0, 1]][(round % 4) as usize];
            for who in order {
                let of = Version { of: version + 1 + who as u64, table: Some(table), read: number, has: has_not };
                stores[who].rewrite(&key, Bytes::from(of.of.to_string()), of).await.unwrap();
                tokio::time::sleep(Duration::from_millis(round % 5)).await;
            }
            version += 3;
            tokio::time::sleep(Duration::from_millis(round * 37 % 400)).await;
        }
        rewrites_settled().await;
        assert_eq!(held(&over, &key).await, Some(version));
        watch.abort();
        assert!(watch.await.unwrap_err().is_cancelled());
        // They met one another, and none read a name's bytes or asked the table for it.
        let met: u64 = bys.iter().map(|by| by.bodies.load(Relaxed)).sum();
        assert_eq!(met, 0);
    }

    /// One writing of a name is told from another by the store's
    /// generation where it gives one, as Google Cloud Storage does, and by
    /// the entity tag where it gives none.
    #[test]
    fn a_generation_tells_one_writing_from_another() {
        let seen = |version: Option<&str>, e_tag: Option<&str>| UpdateVersion { version: version.map(str::to_string), e_tag: e_tag.map(str::to_string) };
        assert!(same(&seen(Some("7"), Some("a")), &seen(Some("7"), Some("b"))));
        assert!(!same(&seen(Some("7"), Some("a")), &seen(Some("8"), Some("a"))));
        assert!(same(&seen(None, Some("a")), &seen(None, Some("a"))));
        assert!(!same(&seen(None, Some("a")), &seen(None, Some("b"))));
        // A generation on one side alone: the tags say.
        assert!(same(&seen(Some("7"), Some("a")), &seen(None, Some("a"))));
        assert!(!same(&seen(None, None), &seen(None, None)));
    }

    /// In S3 such a name is written as any object is, as in a directory:
    /// in one request, on no condition, with nothing said on the object.
    #[tokio::test(start_paused = true)]
    async fn a_table_in_s3_writes_such_names_as_any_object() {
        let _one = one_at_a_time().lock().await;
        let store = Store::open(&"s3://bucket/runs/t1".parse().unwrap(), "us-west-2").unwrap().unwrap();
        assert_eq!(store.url, "s3://bucket/runs/t1");
        assert!(store.again.is_none());
        // What a store so opened does with such a write, over a store that counts.
        let over = memory();
        let by = told(&over);
        let (plain, key, table) = (Store { again: None, ..handle(&by) }, hint(), uuid::Uuid::now_v7());
        let before = rewrites_counted();
        list(&plain, &key, 7, table).await;
        // An earlier version's after it, at once: it lands, nothing putting the two in order.
        list(&plain, &key, 6, table).await;
        assert_eq!((held(&over, &key).await, by.puts.load(Relaxed), by.gets.load(Relaxed)), (Some(6), 2, 0));
        assert!(over.get_opts(&key, GetOptions::new().with_head(true)).await.unwrap().attributes.is_empty());
        assert_eq!(rewrites_counted(), before);
    }

    /// What this module takes from the store's own client, with the client
    /// itself answered by a server here: that a refusal for there being
    /// too many is told by its words, that a write refused on its condition
    /// is told from other failures whether it was to make the name or to
    /// come over a writing, that a write carries its condition and what it
    /// says of itself, and that a head gives the generation and what the
    /// writing says.
    #[tokio::test]
    async fn the_stores_own_client_says_what_is_read_from_it() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        // It counts requests in the process's one count of them, as the tests that go one at a time do.
        let _one = one_at_a_time().lock().await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        // What the server answers each request with, in turn, and what it was sent.
        let answers: Arc<Mutex<std::collections::VecDeque<&'static str>>> = Arc::new(Mutex::new(Default::default()));
        let requests: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let server = {
            let (answers, requests) = (answers.clone(), requests.clone());
            tokio::spawn(async move {
                loop {
                    let (mut socket, _) = listener.accept().await.unwrap();
                    let (answers, requests) = (answers.clone(), requests.clone());
                    tokio::spawn(async move {
                        let mut read = Vec::new();
                        let mut buf = [0u8; 4096];
                        loop {
                            // A request's head, and as many bytes after it as it says.
                            let head = loop {
                                if let Some(at) = read.windows(4).position(|four| four == b"\r\n\r\n") {
                                    break at + 4;
                                }
                                match socket.read(&mut buf).await {
                                    Ok(0) | Err(_) => return,
                                    Ok(n) => read.extend_from_slice(&buf[..n]),
                                }
                            };
                            let said = String::from_utf8_lossy(&read[..head]).to_lowercase();
                            let length: usize = said.lines().find_map(|line| line.strip_prefix("content-length:")).and_then(|length| length.trim().parse().ok()).unwrap_or(0);
                            while read.len() < head + length {
                                match socket.read(&mut buf).await {
                                    Ok(0) | Err(_) => return,
                                    Ok(n) => read.extend_from_slice(&buf[..n]),
                                }
                            }
                            read.drain(..head + length);
                            requests.lock().unwrap().push(said);
                            let answer = answers.lock().unwrap().pop_front().unwrap_or("HTTP/1.1 500 Internal Server Error\r\ncontent-length: 0\r\n\r\n");
                            if socket.write_all(answer.as_bytes()).await.is_err() {
                                return;
                            }
                        }
                    });
                }
            })
        };
        let key = format!(r#"{{"private_key": "none", "private_key_id": "none", "client_email": "none", "disable_oauth": true, "gcs_base_url": "http://127.0.0.1:{port}"}}"#);
        let client: Arc<dyn ObjectStore> = Arc::new(
            GoogleCloudStorageBuilder::new()
                .with_bucket_name("bucket")
                .with_service_account_key(key)
                .with_retry(RetryConfig { max_retries: 0, ..Default::default() })
                .with_client_options(ClientOptions::new().with_allow_http(true))
                .build()
                .unwrap(),
        );
        let name = StorePath::from("table/metadata/version-hint.text");
        let of = Version { of: 3, table: Some(uuid::Uuid::from_u128(7)), read: number, has };
        let over = |generation: &str| PutMode::Update(UpdateVersion { e_tag: None, version: Some(generation.to_string()) });
        let put = |mode: PutMode| client.put_opts(&name, PutPayload::from(Bytes::from_static(b"3")), put_options(mode, &of, false));
        let refuses = |status: &'static str| answers.lock().unwrap().push_back(status);

        refuses("HTTP/1.1 429 Too Many Requests\r\ncontent-length: 4\r\n\r\nrate");
        let err = put(over("12")).await.unwrap_err();
        assert!(too_many(&err) && !anothers(&err), "{err}");
        refuses("HTTP/1.1 412 Precondition Failed\r\ncontent-length: 0\r\n\r\n");
        let err = put(over("12")).await.unwrap_err();
        assert!(anothers(&err) && !too_many(&err), "{err:?}");
        refuses("HTTP/1.1 412 Precondition Failed\r\ncontent-length: 0\r\n\r\n");
        let err = put(PutMode::Create).await.unwrap_err();
        assert!(anothers(&err) && !too_many(&err), "{err:?}");
        refuses("HTTP/1.1 503 Service Unavailable\r\ncontent-length: 0\r\n\r\n");
        let err = put(over("12")).await.unwrap_err();
        assert!(!anothers(&err) && !too_many(&err) && !unanswered(&err), "{err:?}");
        // Taken: the generation it was given is what the next is to come over.
        refuses("HTTP/1.1 200 OK\r\ncontent-length: 0\r\netag: \"abc\"\r\nx-goog-generation: 13\r\n\r\n");
        let taken = UpdateVersion::from(put(over("12")).await.unwrap());
        assert_eq!(taken.version.as_deref(), Some("13"));
        {
            let sent = requests.lock().unwrap();
            assert_eq!(sent.len(), 5);
            for (request, condition) in sent.iter().zip(["12", "12", "0", "12", "12"]) {
                assert!(request.starts_with("put /bucket/table%2fmetadata%2fversion%2dhint%2etext "), "{request}");
                assert!(request.contains(&format!("x-goog-if-generation-match: {condition}\r\n")), "{request}");
                assert!(request.contains("x-goog-meta-siglake-version: 3\r\n"), "{request}");
                assert!(request.contains("x-goog-meta-siglake-table: 00000000-0000-0000-0000-000000000007\r\n"), "{request}");
            }
        }
        // A head says which writing, and what the writing says of itself: no bytes are asked for.
        let rewrites = Rewrites::new(client.clone());
        refuses("HTTP/1.1 200 OK\r\ncontent-length: 2\r\netag: \"abc\"\r\nlast-modified: Fri, 18 Dec 2026 21:00:00 GMT\r\nx-goog-generation: 13\r\nx-goog-meta-siglake-version: 41\r\nx-goog-meta-siglake-table: 00000000-0000-0000-0000-000000000007\r\n\r\n");
        let seen = rewrites.read(&name, number).await.unwrap().unwrap();
        assert_eq!((seen.version.version.as_deref(), seen.rank, seen.table), (Some("13"), Some(41), Some(uuid::Uuid::from_u128(7))));
        assert!(requests.lock().unwrap()[5].starts_with("head /bucket/table%2fmetadata%2fversion%2dhint%2etext "));
        // One that does not say has its bytes read.
        refuses("HTTP/1.1 200 OK\r\ncontent-length: 2\r\netag: \"abd\"\r\nlast-modified: Fri, 18 Dec 2026 21:00:00 GMT\r\nx-goog-generation: 14\r\n\r\n");
        refuses("HTTP/1.1 200 OK\r\ncontent-length: 2\r\netag: \"abd\"\r\nlast-modified: Fri, 18 Dec 2026 21:00:00 GMT\r\nx-goog-generation: 14\r\n\r\n40");
        let seen = rewrites.read(&name, number).await.unwrap().unwrap();
        assert_eq!((seen.version.version.as_deref(), seen.rank, seen.table), (Some("14"), Some(40), None));
        // And one that is not there.
        refuses("HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\n\r\n");
        assert!(rewrites.read(&name, number).await.unwrap().is_none());
        // A version with no list: the name is written with no bytes and
        // the word that it holds nothing, on the same condition.
        let none = Version { of: 4, table: Some(uuid::Uuid::from_u128(7)), read: number, has };
        refuses("HTTP/1.1 200 OK\r\ncontent-length: 0\r\netag: \"abe\"\r\nx-goog-generation: 15\r\n\r\n");
        let taken = UpdateVersion::from(client.put_opts(&name, PutPayload::from(Bytes::new()), put_options(over("13"), &none, true)).await.unwrap());
        assert_eq!(taken.version.as_deref(), Some("15"));
        {
            let sent = requests.lock().unwrap();
            let request = sent.last().unwrap();
            assert!(request.starts_with("put /bucket/table%2fmetadata%2fversion%2dhint%2etext "), "{request}");
            for said in ["content-length: 0\r\n", "x-goog-if-generation-match: 13\r\n", "x-goog-meta-siglake-version: 4\r\n", "x-goog-meta-siglake-holds: nothing\r\n", "x-goog-meta-siglake-table: 00000000-0000-0000-0000-000000000007\r\n"] {
                assert!(request.contains(said), "{said:?} is not in {request}");
            }
        }
        // Its head says which version has none: there are no bytes to ask for, and none are.
        let asked = requests.lock().unwrap().len();
        refuses("HTTP/1.1 200 OK\r\ncontent-length: 0\r\netag: \"abe\"\r\nlast-modified: Fri, 18 Dec 2026 21:00:00 GMT\r\nx-goog-generation: 15\r\nx-goog-meta-siglake-version: 4\r\nx-goog-meta-siglake-holds: nothing\r\nx-goog-meta-siglake-table: 00000000-0000-0000-0000-000000000007\r\n\r\n");
        let seen = rewrites.read(&name, number).await.unwrap().unwrap();
        assert_eq!((seen.version.version.as_deref(), seen.rank, seen.table), (Some("15"), Some(4), Some(uuid::Uuid::from_u128(7))));
        assert_eq!(requests.lock().unwrap().len(), asked + 1);
        // A head that says no version, and bytes that come with a later
        // writing, which says its own: that is what is gone by.
        refuses("HTTP/1.1 200 OK\r\ncontent-length: 2\r\netag: \"abd\"\r\nlast-modified: Fri, 18 Dec 2026 21:00:00 GMT\r\nx-goog-generation: 14\r\n\r\n");
        refuses("HTTP/1.1 200 OK\r\ncontent-length: 0\r\netag: \"abf\"\r\nlast-modified: Fri, 18 Dec 2026 21:00:00 GMT\r\nx-goog-generation: 16\r\nx-goog-meta-siglake-version: 6\r\nx-goog-meta-siglake-holds: nothing\r\nx-goog-meta-siglake-table: 00000000-0000-0000-0000-000000000007\r\n\r\n");
        let seen = rewrites.read(&name, number).await.unwrap().unwrap();
        assert_eq!((seen.version.version.as_deref(), seen.rank, seen.table), (Some("16"), Some(6), Some(uuid::Uuid::from_u128(7))));
        // Taken away, there or not.
        refuses("HTTP/1.1 204 No Content\r\n\r\n");
        client.delete(&name).await.unwrap();
        refuses("HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\n\r\n");
        assert!(matches!(client.delete(&name).await, Err(object_store::Error::NotFound { .. })));
        server.abort();
    }

    /// A writing says on the object which version of which table it is of.
    /// A writer that meets another's there asks for the object's head: it
    /// reads no bytes, and asks nothing of the table where the writing is
    /// its own table's. A later version of its table is left, though its
    /// bytes are none this program can read; another table's is written
    /// over whatever its version; and a writing from before, which says
    /// nothing on the object, has its bytes read as it was.
    #[tokio::test(start_paused = true)]
    async fn a_writing_says_on_the_object_which_version_of_which_table_it_is() {
        let _one = one_at_a_time().lock().await;
        let over = memory();
        let (by_one, by_other) = (told(&over), told(&over));
        let (one, other, key) = (handle(&by_one), handle(&by_other), hint());
        let (ours, theirs) = (uuid::Uuid::now_v7(), uuid::Uuid::now_v7());
        let of = |version: u64, table: uuid::Uuid| Version { of: version, table: Some(table), read: number, has: has_not };
        let before = rewrites_counted();
        // Two programs of one table, turn about: each finds the other's writing and writes over it.
        for version in 1..=6 {
            let store = if version % 2 == 1 { &one } else { &other };
            store.rewrite(&key, Bytes::from(version.to_string()), of(version, ours)).await.unwrap();
            rewrites_settled().await;
            assert_eq!(held(&over, &key).await, Some(version));
            apart().await;
        }
        // The other's 6 is there, and its bytes are none that can be read: the one leaves it for an earlier version.
        other.rewrite(&key, Bytes::from_static(b"of a later program"), of(7, ours)).await.unwrap();
        rewrites_settled().await;
        apart().await;
        one.rewrite(&key, Bytes::from_static(b"5"), of(5, ours)).await.unwrap();
        rewrites_settled().await;
        assert_eq!(over.get(&key).await.unwrap().bytes().await.unwrap().as_ref(), b"of a later program");
        // No bytes were read for any of it, and the table was asked nothing: it has no version, were it asked.
        let counted = rewrites_counted();
        assert_eq!((by_one.bodies.load(Relaxed) + by_other.bodies.load(Relaxed), counted.get_bytes - before.get_bytes, counted.asked_of_the_table - before.asked_of_the_table), (0, 0, 0));
        assert!(counted.heads - before.heads >= 8, "{}", counted.heads - before.heads);
        // A table made where that one was: its first version is written over the other's seventh.
        let made = handle(&told(&over));
        made.rewrite(&key, Bytes::from_static(b"1"), Version { has, ..of(1, theirs) }).await.unwrap();
        rewrites_settled().await;
        assert_eq!(held(&over, &key).await, Some(1));
        // A writing from before, which says nothing on the object: its bytes are read, and the table asked.
        over.put(&key, PutPayload::from(Bytes::from_static(b"9"))).await.unwrap();
        let by = told(&over);
        let later = handle(&by);
        later.rewrite(&key, Bytes::from_static(b"2"), Version { has, ..of(2, theirs) }).await.unwrap();
        rewrites_settled().await;
        let counted = rewrites_counted();
        assert_eq!((held(&over, &key).await, by.bodies.load(Relaxed), counted.asked_of_the_table - before.asked_of_the_table), (Some(9), 1, 1));
        // What it writes there says, and the next to meet it reads no bytes.
        apart().await;
        later.rewrite(&key, Bytes::from_static(b"10"), Version { has, ..of(10, theirs) }).await.unwrap();
        rewrites_settled().await;
        let by = told(&over);
        handle(&by).rewrite(&key, Bytes::from_static(b"3"), of(3, theirs)).await.unwrap();
        rewrites_settled().await;
        assert_eq!((held(&over, &key).await, by.bodies.load(Relaxed), by.puts.load(Relaxed)), (Some(10), 0, 0));
    }

    /// What stands under the name: the version of the table its writing
    /// says on the object that it is of, and whether it says it holds
    /// nothing. `None` where the name is not there.
    async fn stands(over: &Arc<dyn ObjectStore>, key: &StorePath) -> Option<(u64, bool)> {
        let head = over.get_opts(key, GetOptions::new().with_head(true)).await.ok()?;
        let says = |what: &'static str| head.attributes.get(&Attribute::Metadata(what.into())).map(|said| said.as_ref().to_string());
        Some((says(SAYS_VERSION)?.parse().ok()?, says(SAYS_HOLDS).as_deref() == Some("nothing")))
    }

    fn of_table(version: u64, table: uuid::Uuid) -> Version {
        Version { of: version, table: Some(table), read: number, has: has_not }
    }

    /// The list of `version` of `table`, asked to be written under the name.
    async fn list(store: &Store, key: &StorePath, version: u64, table: uuid::Uuid) {
        store.rewrite(key, Bytes::from(version.to_string()), of_table(version, table)).await.unwrap();
    }

    /// `version` of `table` has no list: the name is asked to say so.
    async fn no_list(store: &Store, key: &StorePath, version: u64, table: uuid::Uuid) {
        store.unwrite(key, of_table(version, table)).await.unwrap();
    }

    /// A list from before a program said its version on the object is
    /// under the name. A writer of version 5 asks what is there: the head
    /// says no version, and before the bytes are read another writer's
    /// word that version 6 has no list lands. The bytes read are that
    /// writing's, none, with no version in them: what the object they
    /// came with says of itself is gone by, and version 5 is not written
    /// over it.
    #[tokio::test(start_paused = true)]
    async fn a_writing_that_lands_between_the_head_and_the_bytes_is_gone_by_what_it_says() {
        let _one = one_at_a_time().lock().await;
        let over = memory();
        let by = told(&over);
        let (store, key, table) = (handle(&by), hint(), uuid::Uuid::now_v7());
        over.put(&key, PutPayload::from(Bytes::from_static(b"4"))).await.unwrap();
        *by.rivals_have_none.lock().unwrap() = Some(table);
        by.rivals.lock().unwrap().push_back(6);
        list(&store, &key, 5, table).await;
        rewrites_settled().await;
        assert_eq!(stands(&over, &key).await, Some((6, true)));
        assert_eq!(by.bodies.load(Relaxed), 1);
    }

    /// One writer's list of version 10 was refused, another's being there,
    /// and is read for while a third version, 11, comes to have no list.
    /// The earlier list does not come to stand after that, and the name
    /// says at each version after that there is none.
    #[tokio::test(start_paused = true)]
    async fn a_list_put_off_does_not_stand_after_a_later_version_has_none() {
        let _one = one_at_a_time().lock().await;
        let over = memory();
        let (by_a, by_b) = (told(&over), told(&over));
        let (a, b, key, table) = (handle(&by_a), handle(&by_b), hint(), uuid::Uuid::now_v7());
        list(&b, &key, 8, table).await;
        rewrites_settled().await;
        list(&a, &key, 9, table).await;
        rewrites_settled().await;
        apart().await;
        by_b.get_ms.store(50, Relaxed);
        list(&b, &key, 10, table).await;
        no_list(&a, &key, 11, table).await;
        rewrites_settled().await;
        assert_eq!(stands(&over, &key).await, Some((11, true)));
        for version in [12, 13] {
            apart().await;
            no_list(&a, &key, version, table).await;
        }
        rewrites_settled().await;
        assert_eq!(stands(&over, &key).await, Some((13, true)));
    }

    /// One writer: a list sent at once is not answered, the next version
    /// has none, and then the list lands. It does not stand.
    #[tokio::test(start_paused = true)]
    async fn a_list_not_answered_that_lands_after_a_later_version_has_none_does_not_stand() {
        let _one = one_at_a_time().lock().await;
        let over = memory();
        let by = told(&over);
        let (store, key, table) = (handle(&by), hint(), uuid::Uuid::now_v7());
        list(&store, &key, 1, table).await;
        rewrites_settled().await;
        apart().await;
        no_list(&store, &key, 2, table).await;
        rewrites_settled().await;
        apart().await;
        by.next.lock().unwrap().push_back(Next::Late(REWRITE_AT_ONCE + Duration::from_millis(300)));
        list(&store, &key, 3, table).await;
        no_list(&store, &key, 4, table).await;
        tokio::time::sleep(Duration::from_millis(600)).await;
        rewrites_settled().await;
        assert_eq!(stands(&over, &key).await, Some((4, true)));
        apart().await;
        no_list(&store, &key, 5, table).await;
        rewrites_settled().await;
        assert_eq!(stands(&over, &key).await, Some((5, true)));
    }

    /// A request for a version with no list is given up, the next version
    /// has a list again, and then the request lands: the later list stands.
    #[tokio::test(start_paused = true)]
    async fn a_request_given_up_that_lands_later_does_not_take_a_later_list() {
        let _one = one_at_a_time().lock().await;
        let over = memory();
        let by = told(&over);
        let (store, key, table) = (handle(&by), hint(), uuid::Uuid::now_v7());
        list(&store, &key, 1, table).await;
        rewrites_settled().await;
        apart().await;
        by.next.lock().unwrap().push_back(Next::Late(REWRITE_ANSWER + Duration::from_millis(500)));
        no_list(&store, &key, 2, table).await;
        tokio::time::sleep(REWRITE_ANSWER + Duration::from_millis(50)).await;
        list(&store, &key, 3, table).await;
        tokio::time::sleep(Duration::from_secs(1)).await;
        rewrites_settled().await;
        assert_eq!(stands(&over, &key).await, Some((3, false)));
    }

    /// Three writers: one's list of version 10 is refused and read for,
    /// another's of 12 is written, and the third finds 13 to have none.
    /// The name does not go from 12 to 10.
    #[tokio::test(start_paused = true)]
    async fn three_writers_and_a_version_with_no_list() {
        let _one = one_at_a_time().lock().await;
        let over = memory();
        let (by_a, by_b, by_c) = (told(&over), told(&over), told(&over));
        let (a, b, c, key, table) = (handle(&by_a), handle(&by_b), handle(&by_c), hint(), uuid::Uuid::now_v7());
        list(&b, &key, 8, table).await;
        rewrites_settled().await;
        list(&c, &key, 9, table).await;
        rewrites_settled().await;
        apart().await;
        by_b.get_ms.store(80, Relaxed);
        list(&b, &key, 10, table).await;
        list(&c, &key, 12, table).await;
        assert_eq!(stands(&over, &key).await, Some((12, false)));
        no_list(&a, &key, 13, table).await;
        rewrites_settled().await;
        assert_eq!(stands(&over, &key).await, Some((13, true)));
    }

    /// A version with no list is a writing of its version: a list of an
    /// earlier version that waits is dropped for it, one asked late is not
    /// sent, the versions after are one request each, and a later list is
    /// written over it. In S3 and in a directory the name is taken away.
    #[tokio::test(start_paused = true)]
    async fn a_version_with_no_list_is_a_writing_of_its_version() {
        let _one = one_at_a_time().lock().await;
        let over = memory();
        let by = told(&over);
        let (store, key, table) = (handle(&by), hint(), uuid::Uuid::now_v7());
        list(&store, &key, 1, table).await;
        rewrites_settled().await;
        // The second version's list waits, too soon after the first: the third has none.
        list(&store, &key, 2, table).await;
        no_list(&store, &key, 3, table).await;
        assert_eq!(stands(&over, &key).await, Some((1, false)));
        rewrites_settled().await;
        assert_eq!(stands(&over, &key).await, Some((3, true)));
        // No bytes, which no reader can take for a list; and the second version's list was never sent.
        assert!(over.get(&key).await.unwrap().bytes().await.unwrap().is_empty());
        assert_eq!((by.puts.load(Relaxed), by.deletes.load(Relaxed)), (2, 0));
        // An earlier version's list asked late, and the third's none again: nothing is sent.
        apart().await;
        list(&store, &key, 2, table).await;
        no_list(&store, &key, 3, table).await;
        rewrites_settled().await;
        assert_eq!((stands(&over, &key).await, by.puts.load(Relaxed)), (Some((3, true)), 2));
        // The versions after have none either: one request each, sent at once.
        for version in 4..=5 {
            apart().await;
            no_list(&store, &key, version, table).await;
            assert_eq!(stands(&over, &key).await, Some((version, true)));
        }
        assert_eq!((by.puts.load(Relaxed), by.gets.load(Relaxed)), (4, 1));
        // The table holds fewer again: its list is written over that.
        apart().await;
        list(&store, &key, 6, table).await;
        assert_eq!((stands(&over, &key).await, held(&over, &key).await), (Some((6, false)), Some(6)));
        // Another program of the table, asked for a version with none that is earlier than what stands, leaves it.
        let other = handle(&told(&over));
        no_list(&other, &key, 5, table).await;
        rewrites_settled().await;
        assert_eq!(stands(&over, &key).await, Some((6, false)));
        // Where a name is written as any object is, it is taken away as any is.
        let plain = Store { again: None, ..store.clone() };
        no_list(&plain, &key, 7, table).await;
        assert!(over.get(&key).await.is_err());
        assert_eq!(by.deletes.load(Relaxed), 1);
    }

    /// One handle is asked for an earlier version after a later one: the
    /// keeper, having read a hint that was behind, raises it to the oldest
    /// version kept, and the committer's write of the newest has landed
    /// meanwhile. The handle knows what the name holds, and sends nothing,
    /// whether the earlier one would have gone at once or been put off.
    #[tokio::test(start_paused = true)]
    async fn a_handle_asked_for_an_earlier_version_than_it_wrote_sends_nothing() {
        let _one = one_at_a_time().lock().await;
        let over = memory();
        let by = told(&over);
        let (store, key) = (handle(&by), hint());
        write(&store, &key, 5).await.unwrap();
        rewrites_settled().await;
        let before = (rewrites_counted(), by.puts.load(Relaxed), by.gets.load(Relaxed));
        // Too soon after it to go at once.
        write(&store, &key, 3).await.unwrap();
        rewrites_settled().await;
        assert_eq!(held(&over, &key).await, Some(5));
        // Long enough after to go at once.
        apart().await;
        write(&store, &key, 4).await.unwrap();
        assert_eq!(held(&over, &key).await, Some(5));
        write(&store, &key, 5).await.unwrap();
        rewrites_settled().await;
        assert_eq!((by.puts.load(Relaxed), by.gets.load(Relaxed)), (before.1, before.2));
        assert_eq!(rewrites_counted().skipped - before.0.skipped, 3);
        // A later one is written as ever.
        apart().await;
        write(&store, &key, 6).await.unwrap();
        assert_eq!(held(&over, &key).await, Some(6));
        assert_eq!(by.puts.load(Relaxed) - before.1, 1);
    }

    /// A table that is closed waits for the writes it put off itself, and
    /// not for another table's that the store is refusing; a program about
    /// to end waits for every table's.
    #[tokio::test(start_paused = true)]
    async fn a_table_that_is_closed_waits_for_its_own_names_alone() {
        let _one = one_at_a_time().lock().await;
        let over = memory();
        let (by_one, by_other) = (told(&over), told(&over));
        let (one, other) = (handle(&by_one), handle(&by_other));
        let (key, others) = (hint(), StorePath::from("other/metadata/version-hint.text"));
        write(&one, &key, 1).await.unwrap();
        one.rewrites_settled().await;
        assert_eq!(held(&over, &key).await, Some(1));
        // The other table's name is owed: its store takes no write of it.
        by_other.never.store(true, Relaxed);
        write(&other, &others, 1).await.unwrap();
        let began = Moment::now();
        one.rewrites_settled().await;
        assert_eq!(began.elapsed(), Duration::ZERO);
        // Its own, put off for coming too soon after its last, it waits for.
        write(&one, &key, 2).await.unwrap();
        assert_eq!(held(&over, &key).await, Some(1));
        one.rewrites_settled().await;
        assert_eq!(held(&over, &key).await, Some(2));
        assert!(began.elapsed() <= REWRITES_APART + Duration::from_millis(20), "{:?}", began.elapsed());
        // The wait of a program about to end is for the other's too, which
        // is still owed when the wait runs out: said, and counted, once.
        let left = rewrites_counted().left;
        rewrites_settled().await;
        assert!(began.elapsed() >= REWRITES_SETTLE && began.elapsed() < REWRITE_OWED_FOR, "{:?}", began.elapsed());
        assert_eq!((held(&over, &others).await, rewrites_counted().left - left), (None, 1));
        other.rewrites_settled().await;
        assert_eq!(rewrites_counted().left - left, 1);
        // Given up when it has been owed for as long as one is, the task ends, and there is nothing to wait for.
        tokio::time::sleep(REWRITE_OWED_FOR).await;
        let began = Moment::now();
        rewrites_settled().await;
        assert_eq!((began.elapsed(), rewrites_counted().left - left), (Duration::ZERO, 1));
    }

    /// A write put off on a runtime that is ending: the runtime drops the
    /// task where it is made, and the task's going is said under the names,
    /// which whoever asked for the write must not be holding. The name is
    /// another task's to send from then on.
    #[test]
    fn a_write_put_off_on_a_runtime_that_is_ending_does_not_wait_for_itself() {
        use futures_util::FutureExt;
        let _one = one_at_a_time().blocking_lock();
        let over = memory();
        let (store, key) = (handle(&told(&over)), hint());
        let ended = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let on = ended.handle().clone();
        drop(ended);
        let waiting = REWRITES_WAITING.load(Relaxed);
        {
            let _on = on.enter();
            // A handle's first write of a name is put off, and nothing is awaited before it is.
            assert!(matches!(write(&store, &key, 1).now_or_never(), Some(Ok(()))));
        }
        assert_eq!(REWRITES_WAITING.load(Relaxed), waiting);
        assert!(!store.again.as_ref().unwrap().names.lock().unwrap()[&key].writer);
        // On a runtime that goes on, what waited is sent with the next asked.
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().start_paused(true).build().unwrap();
        runtime.block_on(settling(async { write(&store, &key, 2).await.unwrap() }));
        assert_eq!(runtime.block_on(held(&over, &key)), Some(2));
    }

    /// A name that took no write for longer than one is owed was said to
    /// be behind, and its write given up. Hours later the store takes
    /// writes again and a commit comes: its write is tried and taken, and
    /// the name is not said to be behind before that try.
    #[tokio::test(start_paused = true)]
    async fn a_write_taken_after_a_long_quiet_is_not_said_to_be_behind() {
        let _one = one_at_a_time().lock().await;
        let over = memory();
        let by = told(&over);
        let (store, key) = (handle(&by), hint());
        write(&store, &key, 1).await.unwrap();
        rewrites_settled().await;
        apart().await;
        let before = rewrites_counted();
        by.never.store(true, Relaxed);
        write(&store, &key, 2).await.unwrap();
        tokio::time::sleep(REWRITE_OWED_FOR + REWRITE_ANSWER + Duration::from_secs(2)).await;
        assert_eq!((held(&over, &key).await, rewrites_counted().given_up - before.given_up), (Some(1), 1));
        assert_eq!(store.again.as_ref().unwrap().tasks.load(Relaxed), 0);
        by.never.store(false, Relaxed);
        tokio::time::sleep(Duration::from_secs(3 * 3600)).await;
        write(&store, &key, 3).await.unwrap();
        rewrites_settled().await;
        assert_eq!((held(&over, &key).await, rewrites_counted().given_up - before.given_up), (Some(3), 1));
        // And one that fails then is said, after it has failed.
        apart().await;
        by.never.store(true, Relaxed);
        write(&store, &key, 4).await.unwrap();
        tokio::time::sleep(REWRITE_OWED_FOR + REWRITE_ANSWER + Duration::from_secs(2)).await;
        assert_eq!((held(&over, &key).await, rewrites_counted().given_up - before.given_up), (Some(3), 2));
    }

    /// A write waits, and the runtime its task was on ends. An earlier
    /// version asked for after that, on a runtime that goes on, is not
    /// sent in its place and the newer left with no task to send it.
    #[test]
    fn what_waits_with_no_task_is_sent_when_an_earlier_version_is_asked() {
        let _one = one_at_a_time().blocking_lock();
        let over = memory();
        let (store, key) = (handle(&told(&over)), hint());
        let ended = tokio::runtime::Builder::new_current_thread().enable_all().start_paused(true).build().unwrap();
        ended.block_on(async {
            write(&store, &key, 1).await.unwrap();
            rewrites_settled().await;
            // Too soon after the first: it waits, with a task.
            write(&store, &key, 3).await.unwrap();
        });
        drop(ended);
        {
            let names = store.again.as_ref().unwrap().names.lock().unwrap();
            assert!(!names[&key].writer && names[&key].waiting.as_ref().is_some_and(|owed| owed.asked.version.of == 3));
        }
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().start_paused(true).build().unwrap();
        runtime.block_on(async {
            // Long after, by this runtime's clock and the other's.
            tokio::time::sleep(Duration::from_secs(3600)).await;
            write(&store, &key, 2).await.unwrap();
            rewrites_settled().await;
        });
        assert_eq!(runtime.block_on(held(&over, &key)), Some(3));
        assert!(store.again.as_ref().unwrap().names.lock().unwrap()[&key].waiting.is_none());
    }

    /// To have a name looked at again waits for nothing. A go at the name
    /// may be under way, for as long as the store takes to answer, and
    /// whoever asks is closing a table. The go after it does the looking.
    #[tokio::test(start_paused = true)]
    async fn to_have_a_name_looked_at_again_waits_for_no_go_at_it() {
        let _one = one_at_a_time().lock().await;
        let over = memory();
        let by = told(&over);
        let (store, key) = (handle(&by), hint());
        by.get_ms.store(1500, Relaxed);
        write(&store, &key, 1).await.unwrap();
        // The task has the name, and waits for the store to say what it holds.
        tokio::time::sleep(Duration::from_millis(10)).await;
        let began = Moment::now();
        store.look_again(&key).await;
        assert_eq!(began.elapsed(), Duration::ZERO);
        rewrites_settled().await;
        assert_eq!(held(&over, &key).await, Some(1));
        // Put back behind the handle, which would say it has written version 1.
        by.get_ms.store(0, Relaxed);
        over.put(&key, PutPayload::from(Bytes::from_static(b"0"))).await.unwrap();
        apart().await;
        write(&store, &key, 1).await.unwrap();
        rewrites_settled().await;
        assert_eq!(held(&over, &key).await, Some(1));
    }

    /// The same where the version asked for after is one this handle has
    /// written already, and would send nothing for.
    #[test]
    fn what_waits_with_no_task_is_sent_when_a_version_already_written_is_asked() {
        let _one = one_at_a_time().blocking_lock();
        let over = memory();
        let (store, key) = (handle(&told(&over)), hint());
        let ended = tokio::runtime::Builder::new_current_thread().enable_all().start_paused(true).build().unwrap();
        ended.block_on(async {
            write(&store, &key, 1).await.unwrap();
            rewrites_settled().await;
            write(&store, &key, 3).await.unwrap();
        });
        drop(ended);
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().start_paused(true).build().unwrap();
        runtime.block_on(async {
            tokio::time::sleep(Duration::from_secs(3600)).await;
            write(&store, &key, 1).await.unwrap();
            rewrites_settled().await;
        });
        assert_eq!(runtime.block_on(held(&over, &key)), Some(3));
        assert!(store.again.as_ref().unwrap().names.lock().unwrap()[&key].waiting.is_none());
    }

    #[test]
    fn a_refusal_for_too_many_requests_is_told_from_another() {
        let refused = object_store::Error::Generic { store: "GCS", source: "Error performing PUT https://storage.googleapis.com/b/k in 31ms - Server returned non-2xx status code: 429 Too Many Requests: rate".into() };
        assert!(too_many(&refused));
        let other = object_store::Error::Generic { store: "GCS", source: "Server returned non-2xx status code: 503 Service Unavailable".into() };
        assert!(!too_many(&other));
        assert!(!too_many(&object_store::Error::NotFound { path: "a/429".into(), source: "gone".into() }));
    }

    #[test]
    fn what_waits_for_a_commit_is_held_within_bounds() {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
        let metrics = Arc::new(Metrics::default());
        // Four MiB of the log may be behind what waits. Two batches take
        // them, the second by a byte more than a MiB, and a third, which
        // counts as a MiB though it has none, waits until one is committed.
        let waiting = Waiting::new(4, 1000, 8);
        let waits = Arc::new(AtomicU64::new(0));
        let place = {
            let (handle, metrics, waiting, waits) = (rt.handle().clone(), metrics.clone(), waiting.clone(), waits.clone());
            move |logged| waiting.place(logged, &handle, &metrics, &mut || _ = waits.fetch_add(1, Relaxed))
        };
        let (first, second) = (place(2 << 20), place((1 << 20) + 1));
        assert_eq!((metrics.uncommitted_batches.load(Relaxed), metrics.uncommitted_log_bytes.load(Relaxed)), (2, (3 << 20) + 1));
        let there = place.clone();
        let third = std::thread::spawn(move || drop(there(0)));
        std::thread::sleep(Duration::from_millis(100));
        assert!(!third.is_finished(), "a third batch had a place with the log's share taken");
        assert_eq!(waits.load(Relaxed), 1, "only who waits says so");
        drop(first);
        third.join().unwrap();
        drop(second);
        assert_eq!((metrics.uncommitted_batches.load(Relaxed), metrics.uncommitted_log_bytes.load(Relaxed)), (0, 0));
        assert!(metrics.uncommitted_wait_ns.load(Relaxed) >= 50_000_000);
        // One with more of the log behind it than may wait at all is
        // written when nothing else waits.
        drop(place(1 << 40));
        assert_eq!(metrics.uncommitted_log_bytes.load(Relaxed), 0);
        // The bytes kept of files that wait are counted up to the most and
        // not past it, and taken off when a file waits no longer.
        let one = waiting.keeps(600, &metrics).expect("room for 600 of 1000");
        assert!(waiting.keeps(600, &metrics).is_none());
        // Nor any where the server holds as much as it may of all.
        let held = crate::held::Held::new(1, metrics.clone(), || 2);
        let (full, none) = (Waiting::new(1, 1000, 1), Arc::new(Metrics::default()));
        full.held_to(&held);
        assert!(full.keeps(1, &none).is_none() && none.uncommitted_kept_bytes.load(Relaxed) == 0);
        let other = waiting.keeps(400, &metrics).expect("room for 400 more");
        assert_eq!(metrics.uncommitted_kept_bytes.load(Relaxed), 1000);
        drop((one, other));
        assert_eq!(metrics.uncommitted_kept_bytes.load(Relaxed), 0);
    }

    /// A table leaves the other tables the last quarter of the room from the
    /// first refusal of one of its files, before it is known to be refused,
    /// and has all of it again once the store takes one.
    #[test]
    fn a_table_leaves_the_others_their_room_from_the_first_refusal_of_its_files() {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
        let metrics = Arc::new(Metrics::default());
        let waiting = Waiting::new(1 << 10, 0, 16);
        let (store, _) = Sent::over(u64::MAX);
        let (done, stored) = flume::unbounded();
        let uploader = Arc::new(Uploader::new(rt.handle().clone(), Some(store), &UploadOptions::default(), metrics.clone(), done, waiting.clone()));
        let one = arrow::array::RecordBatch::try_from_iter([("a", Arc::new(arrow::array::Int64Array::from(vec![1])) as arrow::array::ArrayRef)]).unwrap();
        let metadata = crate::parquet_out::encode(&one, &parquet::file::properties::WriterProperties::new(), 0, Vec::new()).unwrap().metadata;
        let job = FileJob {
            relative_path: "data/0.parquet".to_string(),
            bytes: Bytes::from(vec![0u8; 1 << 20]),
            sidecar: None,
            summary: None,
            metadata,
            rows: 1,
            min_ts_ns: 0,
            max_ts_ns: 0,
            day: None,
            tokens: BatchTokens::new(Vec::new(), 1, None),
        };
        // Twelve MiB of the other tables' files are on their way, and the
        // store has refused one of the table's.
        let others = waiting.on_their_way_for_tests(12);
        uploader.refused().refused_once_for_tests();
        assert!(!uploader.refused().is());
        let handed = {
            let uploader = uploader.clone();
            std::thread::spawn(move || uploader.submit(job, &|_| {}, &mut || {}))
        };
        std::thread::sleep(Duration::from_millis(200));
        let waited = !handed.is_finished();
        uploader.refused().taken_for_tests();
        handed.join().unwrap();
        assert_eq!(stored.recv_timeout(Duration::from_secs(60)).expect("the table's file").relative_path, "data/0.parquet");
        assert!(waited, "the table's file took the last quarter of the room");
        drop(others);
    }

    /// Once the store takes a file of a table that it refused one of, the
    /// table's files have all the room again, while others of them are
    /// still on their way.
    #[test]
    fn a_table_has_all_the_room_again_once_the_store_takes_one_of_its_files() {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
        let metrics = Arc::new(Metrics::default());
        let waiting = Waiting::new(1 << 10, 0, 16);
        let (store, _) = Sent::over(u64::MAX);
        let (done, stored) = flume::unbounded();
        let uploader = Arc::new(Uploader::new(rt.handle().clone(), Some(store), &UploadOptions::default(), metrics.clone(), done, waiting.clone()));
        let one = arrow::array::RecordBatch::try_from_iter([("a", Arc::new(arrow::array::Int64Array::from(vec![1])) as arrow::array::ArrayRef)]).unwrap();
        let metadata = crate::parquet_out::encode(&one, &parquet::file::properties::WriterProperties::new(), 0, Vec::new()).unwrap().metadata;
        let job = FileJob {
            relative_path: "data/0.parquet".to_string(),
            bytes: Bytes::from(vec![0u8; 1 << 20]),
            sidecar: None,
            summary: None,
            metadata,
            rows: 1,
            min_ts_ns: 0,
            max_ts_ns: 0,
            day: None,
            tokens: BatchTokens::new(Vec::new(), 1, None),
        };
        // Twelve MiB of the other tables' files are on their way; the store
        // refused two of the table's, and then took one.
        let others = waiting.on_their_way_for_tests(12);
        uploader.refused().refused_once_for_tests();
        uploader.refused().refused_once_for_tests();
        uploader.refused().taken_for_tests();
        let handed = {
            let uploader = uploader.clone();
            std::thread::spawn(move || uploader.submit(job, &|_| {}, &mut || {}))
        };
        std::thread::sleep(Duration::from_millis(300));
        let went = handed.is_finished();
        // So that nothing is left waiting, whatever it did.
        uploader.refused().taken_for_tests();
        handed.join().unwrap();
        assert_eq!(stored.recv_timeout(Duration::from_secs(60)).expect("the table's file").relative_path, "data/0.parquet");
        assert!(went, "the table's file waited for the last quarter of the room");
        drop(others);
    }

    /// A table whose files the store refuses has as many of them waiting as
    /// come, not as many as are sent at once; past a part of the room for
    /// them its senders are told no more, and its workers leave the last
    /// quarter to the other tables, whose files go as they went. Once the
    /// store takes one, all of them go and its senders are told so again.
    #[test]
    fn a_table_whose_files_the_store_refuses_leaves_the_others_their_room() {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
        let metrics = Arc::new(Metrics::default());
        // Sixteen MiB of files may be on their way: four before a table
        // that is refused is told no more, and twelve of such tables.
        let waiting = Waiting::new(1 << 10, 0, 16);
        let options = UploadOptions { max_in_flight: 2, ..Default::default() };
        let table = |store: &Store| {
            let (done, stored) = flume::unbounded();
            (Arc::new(Uploader::new(rt.handle().clone(), Some(store.clone()), &options, metrics.clone(), done, waiting.clone())), stored)
        };
        let ((refusing, sent), (taking, _)) = (Sent::over(u64::MAX), Sent::over(u64::MAX));
        let ((refused, theirs), (other, others)) = (table(&refusing), table(&taking));
        let one = arrow::array::RecordBatch::try_from_iter([("a", Arc::new(arrow::array::Int64Array::from(vec![1])) as arrow::array::ArrayRef)]).unwrap();
        let metadata = crate::parquet_out::encode(&one, &parquet::file::properties::WriterProperties::new(), 0, Vec::new()).unwrap().metadata;
        let job = |n: usize| FileJob {
            relative_path: format!("data/{n}.parquet"),
            bytes: Bytes::from(vec![n as u8; 1 << 20]),
            sidecar: None,
            summary: None,
            metadata: metadata.clone(),
            rows: 1,
            min_ts_ns: 0,
            max_ts_ns: 0,
            day: None,
            tokens: BatchTokens::new(Vec::new(), 1, None),
        };
        let (aside, waits) = (Arc::new(Mutex::new(Vec::new())), Arc::new(AtomicU64::new(0)));
        let hand = |uploader: &Arc<Uploader>, files: std::ops::Range<usize>| {
            let (uploader, jobs, aside, waits) = (uploader.clone(), files.map(&job).collect::<Vec<_>>(), aside.clone(), waits.clone());
            std::thread::spawn(move || jobs.into_iter().for_each(|job| uploader.submit(job, &|begins| aside.lock().unwrap().push(begins), &mut || _ = waits.fetch_add(1, Relaxed))))
        };
        let within = |what: &str, is: &dyn Fn() -> bool| {
            let began = Instant::now();
            while !is() {
                assert!(began.elapsed() < Duration::from_secs(60), "{what}");
                std::thread::sleep(Duration::from_millis(5));
            }
        };
        sent.refusing.store(true, Relaxed);
        // Three files, where two are sent at once: a worker waits for none.
        let handed = hand(&refused, 0..3);
        within("a worker waits behind files that are refused", &|| handed.is_finished());
        within("the table is not known to be refused", &|| refused.refused().is());
        assert_eq!((metrics.tables_refused_by_store.load(Relaxed), other.refused().is()), (1, false));
        // As many wait as may.
        assert!(!refused.refused().no_more());
        hand(&refused, 3..4).join().unwrap();
        assert!(refused.refused().no_more() && !other.refused().no_more());
        // Twelve of its files have room, and its worker is out of the count
        // of those that hold rows while the thirteenth waits, which it says
        // of that one only.
        let before = waits.load(Relaxed);
        let handed = hand(&refused, 4..13);
        within("twelve files do not have room", &|| waiting.on_their_way() == 12);
        std::thread::sleep(Duration::from_millis(300));
        assert!(!handed.is_finished() && waiting.on_their_way() == 12);
        assert_eq!((aside.lock().unwrap().last(), waits.load(Relaxed)), (Some(&true), before + 1));
        // The other table's go all the while, larger than what is left by
        // the end of them.
        hand(&other, 0..40).join().unwrap();
        for _ in 0..40 {
            others.recv_timeout(Duration::from_secs(60)).expect("the other table's file");
        }
        assert!(theirs.is_empty() && !handed.is_finished());
        // The store takes them: every one is stored, once.
        sent.refusing.store(false, Relaxed);
        let mut stored: Vec<String> = (0..13).map(|_| theirs.recv_timeout(Duration::from_secs(60)).expect("a file that was refused").relative_path).collect();
        handed.join().unwrap();
        stored.sort();
        let mut all: Vec<String> = (0..13).map(|n| format!("data/{n}.parquet")).collect();
        all.sort();
        assert_eq!(stored, all);
        assert!(!refused.refused().is() && !refused.refused().no_more() && aside.lock().unwrap().last() == Some(&false));
        assert_eq!((metrics.tables_refused_by_store.load(Relaxed), metrics.uploads_in_flight.load(Relaxed), waiting.on_their_way()), (0, 0, 0));
        // A store that answers nothing at all is known by the worker that
        // waits for one of the files it has: its later ones wait by
        // themselves, and the worker for none.
        sent.slow_ms.store(3_600_000, Relaxed);
        sent.refusing.store(true, Relaxed);
        let handed = hand(&refused, 13..17);
        within("a worker waits behind files that are not answered for", &|| handed.is_finished());
        assert!(refused.refused().is() && refused.refused().no_more() && sent.refused.load(Relaxed) > 0 && theirs.is_empty());
        // Told never to, it is never told no more, however much waits.
        let never = Refused::new("a table".into(), metrics.clone(), Waiting::new(1, 0, 16).refusing_at(Some(0)));
        never.is.send_replace(true);
        let _all = never.waiting.under_way.clone().try_acquire_many_owned(16).unwrap();
        assert!(!never.no_more());
        assert_eq!([None, Some(5), Some(100)].map(|mib| Waiting::new(1, 0, 16).refusing_at(mib).refused), [Some(4), Some(5), Some(16)]);
    }

    /// Files go to the store as many at once as their bytes have room for: a
    /// small one waits behind a long one, and one longer than all the room
    /// goes when nothing else does.
    #[tokio::test]
    async fn files_on_their_way_to_the_store_are_bounded_by_their_bytes() {
        let waiting = Waiting::new(4, 1000, 8);
        let soon = |bytes: usize| tokio::time::timeout(Duration::from_millis(50), waiting.way(waiting.permits(bytes)));
        let (long, small) = (soon(7 << 20).await.unwrap(), soon(10).await.unwrap());
        assert!(soon(10).await.is_err());
        drop(small);
        let small = soon(1 << 20).await.unwrap();
        assert!(soon(1 << 40).await.is_err());
        drop((long, small));
        let longest = soon(1 << 40).await.unwrap();
        assert!(soon(1).await.is_err());
        drop(longest);
        assert_eq!(waiting.under_way.available_permits(), 8);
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
