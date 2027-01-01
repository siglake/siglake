//! `siglake serve`: the OTLP endpoint.
//!
//! One acceptor deals connections round-robin to ingest threads. Each ingest
//! thread runs its own single-threaded runtime and owns one shard: the open
//! segment and the write-ahead log for the requests it accepts. Nothing on the
//! request path is shared between ingest threads.
//!
//! A server writes the table it is started with, and with `--tables-root`
//! any number of others, of logs, of traces and of metrics, each named by
//! the requests meant for it (the header `siglake-table`, as Quickwit's OTLP
//! endpoint is told the index by a header). The endpoint a request comes to
//! says which kind of telemetry it is, and a table takes its own kind
//! alone. A sender of all three kinds names a workspace instead (the header
//! `siglake-workspace`): a namespace whose tables `logs`, `traces` and
//! `metrics` take each kind. A table is written as it was made, its kind
//! and the indexes of its files being its own and not the server's
//! ([`Tables::settings_as_made`]); the rest is the server's settings. It is
//! at the root's `<namespace>/<name>`; it has workers, a committer and a
//! log of its own (an [`Engine`]), and on each ingest thread that has had a
//! request for it an open segment of its own (a lane).
//! The tables share what the server has: its memory for requests held as
//! they arrived, its count of workers that hold rows, its places for
//! merges and its memory for files kept for them ([`Shared`]), so that a
//! server of many tables takes what a server of one does. A table's first
//! worker is never held back by the others.
//!
//! Accepting a request means: read the body, decompress it, check the framing
//! and count the records, append the body to the shard's open segment (and the
//! log), acknowledge. Decoding happens later, on the workers.
//!
//! Nothing stands in front of the servers of a table but what spreads
//! connections among them, a Kubernetes Service for one, and that spreads a
//! connection once, when it is opened. So a server asks each sender to open
//! another connection now and then (`--max-connection-age-secs`): a server
//! added to the fleet is then given its share within that time by senders
//! that would otherwise have stayed where they first landed. Told to stop,
//! a server asks the same of every connection and answers what is under
//! way on them before it writes out what it holds.

use std::borrow::Cow;
use std::collections::HashMap;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use bytes::Bytes;
use clap::Args;
use http_body_util::combinators::BoxBody;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::header::{HeaderMap, HeaderValue, AUTHORIZATION, CONTENT_ENCODING, CONTENT_LENGTH, CONTENT_TYPE, ORIGIN, WWW_AUTHENTICATE};
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, watch, Mutex, OwnedSemaphorePermit, Semaphore};

use crate::batch::Signal;
use crate::catalog::TableName;
use crate::commit::Log;
use crate::engine::{Engine, EngineArgs, Shared};
use crate::iceberg::Retention;
use crate::sink::SinkSpec;
use crate::metrics::{spawn_reporter, unix_ms, Metrics};
use crate::pipeline::{Segment, SegmentSender};
use crate::tokens::{Denied, Right, Tokens};
use crate::wal::{NotListed, WalSync, WalThread, WalWriter};
use crate::wire::{encoding_named, inflate_asking, Encoding, InflateError};


/// The MiB of requests held as they arrived before requests wait
/// (`--max-segments`). Told, it is as many segments of the full size, and
/// never fewer than the threads. Not told, it is two segments for each
/// thread and one for each worker, and at most an eighth of the memory the
/// process may count on, though a segment for each thread at the least:
/// what suits a machine's memory would be a fifth of a container of 8 GiB
/// with sixteen threads.
fn requests_budget_mib(threads: usize, workers: usize, segment_mb: usize, told: usize, may_count_on: u64) -> usize {
    let segment = segment_mb.max(1);
    let budget = match told {
        0 => {
            let wanted = (threads * 2 + workers) * segment;
            (crate::metrics::an_eighth_at_most(wanted as u64, may_count_on) as usize).max(threads * segment)
        }
        told => told.max(threads) * segment,
    };
    budget.min(u32::MAX as usize >> 4)
}

/// The MiB a server keeps for merges at the most, if it merges: its own
/// table's, or those that requests name, whose engines are not begun yet.
fn kept_for_merges(args: &ServeArgs, own: bool) -> Option<u64> {
    (own || (args.tables_root.is_some() && args.engine.merge)).then_some(args.engine.merge_keep_mb)
}

/// What a server says at its start of the memory it may use and of the
/// three things it holds by a default that follows it: all of ingest
/// (`all_mib`, zero for no such bound), and of that the files kept for their
/// merges and the requests. `merge_keep_mb` is `None`
/// for a server that merges nothing, which keeps no file whatever the flag
/// says.
fn memory_line(may_use: u64, of_a_group: bool, all_mib: u64, merge_keep_mb: Option<u64>, requests_mib: usize) -> String {
    let may = match (may_use, of_a_group) {
        (0, _) => "what the process may use could not be read".to_string(),
        (bytes, true) => format!("the process may use {} MiB (its control group's limit)", bytes >> 20),
        (bytes, false) => format!("the process may use {} MiB (the machine's)", bytes >> 20),
    };
    let all = match all_mib {
        0 => "nothing holds its parts to it together (--ingest-memory-mb)".to_string(),
        mib => format!("batches end sooner where {mib} MiB are held (--ingest-memory-mb)"),
    };
    let kept = match merge_keep_mb {
        None => "no files are kept for merges, since this server merges none".to_string(),
        Some(0) => "no files are kept for the merges (--merge-keep-mb)".to_string(),
        Some(mib) => format!("up to {mib} MiB of committed files are kept for the merges (--merge-keep-mb)"),
    };
    format!("memory: {may}; {all}; {kept}, and requests wait when {requests_mib} MiB of them are held (--max-segments)")
}

fn default_threads() -> usize {
    std::thread::available_parallelism().map(|n| n.get()).unwrap_or(4)
}

#[derive(Args, Debug)]
pub struct ServeArgs {
    /// Address for OTLP/HTTP and OTLP/gRPC (both on one port).
    #[arg(long, default_value = "0.0.0.0:4318")]
    pub listen: SocketAddr,
    /// Threads that accept requests. Each owns one shard and one WAL writer.
    #[arg(long, default_value_t = default_threads())]
    pub ingest_threads: usize,
    /// Hand a shard's segment to the workers at this many MiB...
    #[arg(long, default_value_t = 32)]
    pub segment_mb: usize,
    /// ...or when it is this many seconds old.
    #[arg(long, default_value_t = 1.0)]
    pub max_segment_age_secs: f64,
    /// Largest OTLP/HTTP request body as it arrives, in MiB. The three
    /// limits are Quickwit's defaults.
    #[arg(long, default_value_t = 10)]
    pub max_body_mb: usize,
    /// Largest OTLP/HTTP request body after decompression, in MiB.
    #[arg(long, default_value_t = 256)]
    pub max_decompressed_mb: usize,
    /// Largest OTLP/gRPC message, as it arrives and after decompression, in MiB.
    #[arg(long, default_value_t = 20)]
    pub max_grpc_message_mb: usize,
    /// Most rows (log records, spans or data points) in one request. A row
    /// takes a server memory whatever it says, some hundred bytes of every
    /// column's, where a record that says nothing is two bytes of a request:
    /// the bytes a request may be do not bound what its rows take, and this
    /// does. A shard's segment is handed to the workers at as many rows too.
    #[arg(long, default_value_t = 1 << 20, value_parser = clap::value_parser!(u64).range(1..))]
    pub max_request_rows: u64,
    /// Largest row (log record, span or data point), in MiB of all its
    /// columns together with what its resource, its scope and its metric say.
    /// Rows are written so many at a time as a worker has memory for, and one
    /// row is not cut in two: a text takes a worker up to seventeen times its
    /// length. A request with a larger one is refused whole, with 413. More
    /// than 2,032 MiB no table takes.
    #[arg(long, default_value_t = 128, value_parser = clap::builder::RangedU64ValueParser::<usize>::new().range(1..=2032))]
    pub max_row_mb: usize,
    /// Memory for requests held as they arrived (in segments that are open,
    /// queued or being decoded) before requests wait, as this many segments
    /// of the full size. Zero picks twice the thread count and one for each
    /// worker, or an eighth of the memory the process may use where that is
    /// less (its container's limit, or the machine's memory), and never
    /// fewer than one for each thread. It is counted by the MiB, so that
    /// the small segments of many tables take what they hold and not a full
    /// segment's share each.
    #[arg(long, default_value_t = 0)]
    pub max_segments: usize,
    /// Directory for the write-ahead log: a request is acknowledged once it
    /// is there, and an earlier run's requests are read back from it.
    #[arg(long, default_value = "siglake-data/wal")]
    pub wal_dir: Option<PathBuf>,
    /// Keep no write-ahead log: an acknowledged request lives only in memory
    /// until its file is committed, and is lost if the server stops first.
    #[arg(long)]
    pub no_wal: bool,
    /// Stop at damage in the log. A start that finds a file of its log
    /// damaged (bytes that are no whole request with a whole request after
    /// them, or a request whole by its checksum that does not read back)
    /// goes on unless told this: it keeps the file as it found it under
    /// `damaged` in --wal-dir, replays every request it can read, and says
    /// what it left out, which may have been acknowledged and is not in
    /// the table. With this the start ends there instead and says where,
    /// with nothing replayed of that file and the file left as it was
    /// found, and a table whose log is found so later is not opened. For
    /// where a server that takes nothing is the lesser harm. Whoever may
    /// send requests can bring such a stop about: a request cut short by
    /// a kill that holds what reads as a whole request is not told from
    /// one whose length damage changed, and is damage.
    #[arg(long)]
    pub wal_stop_at_damage: bool,
    /// Stop where a table is found to bear another record of this server's
    /// log than its own as rows are to be committed to it. Rows that this
    /// server read back from its log may be in the table by then, put there
    /// by a commit of the server before it that was made late, and are put
    /// in twice by a server that goes on. The line that it stops with says
    /// whose the record most likely is; the rows it had not committed are in
    /// the log, and the next start goes by that record. On unless
    /// `--wal-stop-at-another-record=false`: then the server says that line
    /// and goes on, and rows may be in the table twice, as in every release
    /// before 1.0.5. For where two servers are found to run under one log's
    /// name, until one of them has a log of its own, or where the catalog's
    /// address cannot be mended at once.
    #[arg(long, default_value_t = true, num_args = 0..=1, default_missing_value = "true", action = clap::ArgAction::Set, overrides_with = "wal_stop_at_another_record")]
    pub wal_stop_at_another_record: bool,
    /// The file of tokens: with it a request is taken
    /// only if it bears one of them (`Authorization: Bearer <token>`) that
    /// may send to the workspace the request is for. Default: the file the
    /// environment's SIGLAKE_TOKENS names, and without either every request
    /// is taken.
    #[arg(long)]
    pub tokens: Option<PathBuf>,
    /// The file of limits: what each workspace may send
    /// this server a second, in MiB and in rows. A request of a workspace
    /// that has sent what it may is answered 429 and sent again. Default:
    /// the file the environment's SIGLAKE_LIMITS names, and without either
    /// no workspace is held to anything.
    #[arg(long)]
    pub limits: Option<PathBuf>,
    /// Seconds for which a request that was taken is remembered at the
    /// least, and twice as long at the most, so that the same request sent
    /// again is not taken twice: it is answered as taken,
    /// with a partial success that says it was taken before. Two requests
    /// are the same when they are for the same table and their bytes,
    /// decompressed, are the same; a sender that means to send the same
    /// bytes twice gives each an `Idempotency-Key` header of its own. What
    /// is remembered is kept through a restart, beside the log. Each
    /// server remembers what it took itself. 0 remembers nothing: a
    /// request sent again is then in its table twice.
    #[arg(long, default_value_t = 600)]
    pub remember_requests: u64,
    /// The most requests remembered of one stretch of --remember-requests
    /// seconds, of which two are kept: about forty bytes of memory a
    /// request. Past it the oldest are forgotten sooner than their time
    /// to make room for the newest, and `siglake_requests_forgotten_early`
    /// counts them.
    #[arg(long, default_value_t = 1 << 21)]
    pub remember_requests_most: usize,
    /// When a request is acknowledged: none (handed to the WAL writer) or
    /// data (after fdatasync).
    #[arg(long, default_value = "data")]
    pub wal_sync: WalSync,
    /// Seconds a connection is kept before the server asks its sender to
    /// open another: a request under way is answered, and with it HTTP/2
    /// is told GOAWAY and HTTP/1 `Connection: close`. Behind something
    /// that spreads connections and not requests this is what gives a
    /// server just added its share from senders that keep their
    /// connections. Each connection's age is taken up to a tenth either
    /// side, so that they do not all end together. Zero keeps a connection
    /// for as long as its sender does.
    #[arg(long, default_value_t = 300.0)]
    pub max_connection_age_secs: f64,
    /// How long a request may wait for the server to have room for it, in
    /// seconds: for memory for its rows, which there is none of while the
    /// workers are behind or hold what may wait for a commit
    /// (--max-uncommitted-mb), and for the workers' queue. One whose rows
    /// have to be measured first waits for that as long at the most, and
    /// then for room. A request that
    /// has waited this long is refused with 429 and told to send again in
    /// a second (UNAVAILABLE over gRPC), with none of it taken. Zero lets a
    /// request wait for as long as it takes, but for a table too far behind
    /// (--merge-old-refuse-rows) four seconds. Four seconds is several times
    /// what a request waits in a server that is busy and not full: 0.63 s
    /// at the longest in a billion rows without pause, and 2.2 s was the
    /// slowest answer of any kind in ten billion.
    #[arg(long, default_value_t = 4.0)]
    pub max_wait_secs: f64,
    /// The location under which the tables that requests name are kept,
    /// s3://bucket/prefix, gs://bucket/prefix or file:///dir. A request with the header
    /// `siglake-table: [namespace.]name` goes to the table at
    /// <root>/<namespace>/<name> (the namespace `default` when none is
    /// given), and one with the header `siglake-workspace: namespace` to that
    /// namespace's table `logs`, `traces` or `metrics`, by the endpoint it
    /// came to. One with neither goes to this server's own table when the
    /// endpoint is of its kind, and otherwise to the workspace `default`. A
    /// table is written with the kind and the indexes it was made with and
    /// this server's other settings. Without a root the server writes the
    /// one table of `--sink`, takes that table's kind of telemetry alone and
    /// refuses a request that names another.
    #[arg(long)]
    pub tables_root: Option<SinkSpec>,
    /// Named tables a server has open at once. A request that names one
    /// more is told to send again (503), and the table longest without a
    /// request gives way to it once it has been without one for
    /// --table-evict-secs.
    #[arg(long, default_value_t = 16)]
    pub max_tables: usize,
    /// Seconds a named table goes without a request before the server
    /// closes it: its last rows are committed, its threads end, and it is
    /// no longer one of the tables the server has open. A request that
    /// names it afterwards opens it again. 0 never closes one for that.
    #[arg(long, default_value_t = 300.0)]
    pub table_idle_secs: f64,
    /// Seconds without a request after which a named table gives way when
    /// the server has as many open as it may and a request names another.
    #[arg(long, default_value_t = 10.0)]
    pub table_evict_secs: f64,
    /// Requests make tables: one for a table that is not there has it
    /// made, for the kind of telemetry the request is, with the indexes a
    /// table of the kind has by default (this server's --index if its own
    /// table is of the kind). Without this a request makes none: such a one
    /// is answered 404, and tables are made ahead of time with `siglake
    /// create-table` or `siglake create-workspace`, where a table's own settings
    /// are said. Nothing bounds how many tables requests can make, since a
    /// table no request names is closed: for a small cluster whose
    /// senders are its own.
    #[arg(long)]
    pub new_tables: bool,
    /// Append a JSON snapshot of the counters to this file every second. What
    /// an earlier run wrote there is taken away when the server starts.
    #[arg(long)]
    pub stats_log: Option<PathBuf>,
    #[command(flatten)]
    pub engine: EngineArgs,
}

struct OpenSegment {
    id: u64,
    payloads: Vec<Bytes>,
    /// For each payload, where its sender is to be told what was mended in it.
    from: Vec<Option<Arc<crate::repairs::Untold>>>,
    /// What its requests are remembered by, where the server remembers them.
    keys: Vec<crate::seen::Key>,
    bytes: usize,
    records: u64,
    created: Instant,
    wal_path: Option<PathBuf>,
    /// The bytes it has in the write-ahead log.
    logged: u64,
    /// The number its log's writer gave the last of its frames
    /// ([`crate::wal::Synced`]).
    last_frame: Option<u64>,
    /// The memory this segment has taken of the server's, a permit a MiB,
    /// and how many bytes that is.
    permit: OwnedSemaphorePermit,
    room: usize,
}

/// What one permit of the server's memory for segments stands for.
const PERMIT_BYTES: usize = 1 << 20;

struct ShardState {
    open: Option<OpenSegment>,
    next_id: u64,
}

impl ServeArgs {
    /// Where the write-ahead log is kept, if one is.
    pub fn wal(&self) -> Option<&PathBuf> {
        self.wal_dir.as_ref().filter(|_| !self.no_wal)
    }

    /// Whether this start may leave versions of a table out, or make one
    /// anew. Such a one looks at the files that it was given before it opens
    /// a table, to end with nothing changed where it lacks one. Any other
    /// takes nothing away as it opens them, and looks after that: a
    /// directory that is made with a table may be where such a file is to be.
    fn looks_first(&self) -> bool {
        self.engine.go_on_from_older_version || self.engine.make_over_old_files
    }
}

/// What one ingest thread holds of one table: the segment that is open, and
/// the log its requests go to.
struct Lane {
    state: Mutex<ShardState>,
    sender: SegmentSender,
    wal: Option<WalWriter>,
    /// Set, with the state's lock held, when the lane's table is closed
    /// for want of requests: nothing more is added to the lane, and a
    /// request that finds it so asks for the table again.
    closed: AtomicBool,
    /// When a request last named the lane's table, in unix milliseconds:
    /// one clock for all of a table's lanes.
    used: Arc<AtomicU64>,
    /// The shape of the lane's table: which kind of telemetry it takes, and
    /// how the rows of a request for it are counted.
    shape: crate::batch::Shape,
    /// What the lane's table has taken, counted for the table alone.
    taken: Arc<Taken>,
    /// The workspace the lane's table is in, which is what a limit is for.
    workspace: Arc<str>,
    /// What the keys of the table's requests are made with ([`crate::seen::key`]).
    seed: u64,
}

/// What one table has taken since the server started: the counters a table
/// has to itself, where the server's own are sums over all of them. They
/// outlive the table's closing for want of requests and its opening again.
#[derive(Default)]
struct Taken {
    requests: AtomicU64,
    records: AtomicU64,
    bytes: AtomicU64,
    wire_bytes: AtomicU64,
    /// What was mended inside the table's records, counted where they are
    /// decoded ([`crate::repairs`]).
    mended: Arc<crate::repairs::Mended>,
}

/// The counters of each table in `taken`, as lines of the Prometheus text
/// format beside the server's own: the same names with `table_` before
/// them, and the workspace and the table as labels.
fn taken_text(taken: &std::collections::BTreeMap<String, Arc<Taken>>, text: &mut String) {
    for (name, taken) in taken {
        let (workspace, table) = name.split_once('.').unwrap_or((DEFAULT_WORKSPACE, name));
        let mended = &taken.mended;
        for (counter, value) in [
            ("requests", &taken.requests),
            ("records_in", &taken.records),
            ("bytes_in", &taken.bytes),
            ("wire_bytes_in", &taken.wire_bytes),
            ("repaired_text", &mended.text),
            ("repaired_cut", &mended.cut),
            ("repaired_ids", &mended.ids),
        ] {
            text.push_str(&format!("siglake_table_{counter}{{workspace=\"{workspace}\",table=\"{table}\"}} {}\n", value.load(Relaxed)));
        }
    }
}

/// What `/metrics` says in place of the series that carry a workspace's
/// or a table's name, to a request that is not told them
/// ([`metrics_text`]): a comment, which a scrape passes over.
const NAMES_LEFT_OUT: &str = "# siglake_table_{requests,records_in,bytes_in,wire_bytes_in,repaired_text,repaired_cut,repaired_ids} and siglake_workspace_refused_limit are left out: they name workspaces and tables, and this server says them to a token for every workspace\n";

/// Whether a request for `/metrics` is told the series that carry a
/// workspace's or a table's name. On a server with tokens they are for a
/// token that may ask of every workspace (`"ask": ["*"]`), which is the
/// one a reader takes for what it says of itself, and whoever runs the
/// two has it: who sends to one workspace is not told which others send
/// here, how much, or how often they are refused. Without tokens anyone is
/// told.
fn told_of_every_workspace(tokens: Option<&Tokens>, authorization: Option<&[u8]>) -> bool {
    match tokens {
        None => true,
        Some(tokens) => tokens.workspaces(authorization, Right::Ask).is_ok_and(|may_ask_of| may_ask_of.iter().any(|workspace| workspace == "*")),
    }
}

/// What `/metrics` answers a request that bore `authorization`: the
/// server's own sums, which name nothing, to anyone; and each table's
/// counters and each workspace's refusals to who may be told of every
/// workspace ([`told_of_every_workspace`]), with [`NAMES_LEFT_OUT`] in
/// their place otherwise.
fn metrics_text(shard: &Shard, authorization: Option<&[u8]>) -> String {
    let mut text = crate::metrics::prometheus(&shard.metrics.snapshot());
    if told_of_every_workspace(shard.tokens.as_deref(), authorization) {
        if let Some(tables) = &shard.tables {
            taken_text(&tables.taken.lock().expect("the tables' counters"), &mut text);
        }
        if let Some(limits) = &shard.limited {
            limits.refused_text(&mut text);
        }
    } else {
        text.push_str(NAMES_LEFT_OUT);
    }
    if let Some(seen) = &shard.seen {
        seen.text(&mut text);
    }
    text
}

/// The request header that names the table a request's rows are for.
pub const TABLE_HEADER: &str = "siglake-table";

/// The table a request names, if it names one: `[namespace.]name`, each of
/// lower-case letters, digits and `_`, beginning with a letter, at most 64
/// long. The names become part of a location and of a directory's name.
fn table_named(value: &[u8]) -> Result<TableName, Refusal> {
    let named = std::str::from_utf8(value).ok().and_then(|value| match value.split_once('.') {
        Some((namespace, table)) => Some(TableName { namespace: name_part(namespace)?, table: name_part(table)? }),
        None => Some(TableName { namespace: DEFAULT_WORKSPACE.to_string(), table: name_part(value)? }),
    });
    named.ok_or(Refusal(StatusCode::BAD_REQUEST, "siglake-table is [namespace.]name, of lower-case letters, digits and _".into()))
}

/// One part of a table's name, if it is one.
fn name_part(part: &str) -> Option<String> {
    let fits = !part.is_empty() && part.len() <= 64 && part.as_bytes()[0].is_ascii_lowercase() && part.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
    fits.then(|| part.to_string())
}

/// The request header that names the workspace a request's rows are for: a
/// namespace with a table for each kind of telemetry, named `logs`,
/// `traces` and `metrics`. A sender that sets it once has each kind go to
/// its table, since the endpoint says which kind a request is.
pub const WORKSPACE_HEADER: &str = "siglake-workspace";

/// The workspace of a request that names neither a table nor a workspace,
/// and the namespace of a table named without one.
pub const DEFAULT_WORKSPACE: &str = "default";

fn workspace_named(value: &[u8]) -> Result<String, Refusal> {
    let named = std::str::from_utf8(value).ok().and_then(name_part);
    named.ok_or(Refusal(StatusCode::BAD_REQUEST, "siglake-workspace is a name of lower-case letters, digits and _".into()))
}

/// What a request says of where its rows go: the kind of telemetry its
/// endpoint takes, and the table or the workspace a header names.
#[derive(Clone, Copy)]
struct Addressed<'a> {
    signal: Signal,
    table: Option<&'a HeaderValue>,
    workspace: Option<&'a HeaderValue>,
    /// Where what is mended in the request is kept for its sender to be
    /// told ([`Sender`]), if it has one that can be.
    untold: Option<&'a Arc<crate::repairs::Untold>>,
    /// What the sender calls the request, if it gave it a name of its own
    /// ([`KEY_HEADER`]).
    key: Option<&'a HeaderValue>,
}

impl<'a> Addressed<'a> {
    /// Log records for the table named, or with none named.
    #[cfg(test)]
    fn logs(table: Option<&'a HeaderValue>) -> Self {
        Addressed { signal: Signal::Logs, table, workspace: None, untold: None, key: None }
    }

    /// The same, from a sender that is told what is mended in it.
    fn telling(self, untold: &'a Arc<crate::repairs::Untold>) -> Self {
        Addressed { untold: Some(untold), ..self }
    }
}

/// One connection, as far as telling its sender what was mended in its
/// requests goes ([`crate::repairs::Untold`]): for each table it has sent
/// to, as its headers named it, what there is to tell. Kept by connection
/// and by table, so that a sender is told of its own requests, and behind
/// something that puts several senders' requests on one connection at
/// least of its own table's.
#[derive(Default)]
struct Sender {
    untold: std::sync::Mutex<Vec<(Box<[u8]>, Arc<crate::repairs::Untold>)>>,
}

impl Sender {
    /// As many tables as one connection is kept told of: of the one it
    /// has gone longest without naming, nothing is said once there are more.
    const TABLES: usize = 8;

    /// Where what is mended in a request of the kind `signal` with these
    /// headers is kept for this connection.
    fn untold(&self, named: &Named, signal: Signal) -> Arc<crate::repairs::Untold> {
        let (which, value): (u8, &[u8]) = match (&named.table, &named.workspace) {
            (Some(table), _) => (b't', table.as_bytes()),
            (None, Some(workspace)) => (b'w', workspace.as_bytes()),
            (None, None) => (b'o', b""),
        };
        let key = [&[signal as u8, which][..], value].concat();
        let mut untold = self.untold.lock().expect("a connection's tables");
        // The one named last is first.
        if let Some(at) = untold.iter().position(|(known, _)| **known == *key) {
            let known = untold.remove(at);
            untold.insert(0, known);
        } else {
            untold.truncate(Self::TABLES - 1);
            untold.insert(0, (key.into_boxed_slice(), Arc::default()));
        }
        untold[0].1.clone()
    }
}

/// What a request that was taken is answered with: nothing, or what was
/// mended in the earlier requests of its connection for its table, which
/// is told once.
fn told(shard: &Shard, untold: &crate::repairs::Untold) -> Option<String> {
    let (requests, mended) = untold.take()?;
    shard.metrics.partial_success.fetch_add(1, Relaxed);
    Some(crate::repairs::said(requests, mended))
}

/// What became of a request that was not refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Took {
    /// Its rows are taken.
    Now,
    /// They were taken before, when the same request came the first time,
    /// and are not taken again ([`crate::seen`]).
    Before,
}

/// What the sender of a request that was taken before is told.
const TAKEN_BEFORE: &str = "this request was taken before and is not taken again: its rows are in the table once";

/// What a request that was not refused is answered with, if anything: that
/// it was taken before, and what [`told`] says.
fn say(shard: &Shard, took: Took, untold: &crate::repairs::Untold) -> Option<String> {
    match (took, told(shard, untold)) {
        (Took::Now, mended) => mended,
        (Took::Before, None) => Some(TAKEN_BEFORE.to_string()),
        (Took::Before, Some(mended)) => Some(format!("{TAKEN_BEFORE}; {mended}")),
    }
}

/// An export response whose partial success rejects nothing and says
/// `message`: the form OTLP gives a server for telling a sender something
/// of a request it took whole. The three kinds' responses are the same
/// bytes: the partial success is field 1 of each, and its message field 2.
fn partial_success(message: &str) -> Bytes {
    let mut partial = Vec::with_capacity(message.len() + 4);
    crate::pb::put_bytes(&mut partial, 2, message.as_bytes());
    let mut response = Vec::with_capacity(partial.len() + 4);
    crate::pb::put_bytes(&mut response, 1, &partial);
    Bytes::from(response)
}

/// The same as JSON.
fn partial_success_json(message: &str) -> Bytes {
    Bytes::from(serde_json::json!({"partialSuccess": {"errorMessage": message}}).to_string())
}

/// The header by which a sender gives a request a name of its own. A
/// request is known again by its bytes and its table ([`crate::seen`]);
/// with this header also by the name, so that a sender that means to send
/// the same bytes twice has both taken, and one that sends a request again
/// under the name it had has it taken once.
pub const KEY_HEADER: &str = "idempotency-key";

/// The two headers of a request that say where its rows go, and the one
/// that names the request, taken from it before its body is read.
struct Named {
    table: Option<HeaderValue>,
    workspace: Option<HeaderValue>,
    key: Option<HeaderValue>,
}

impl Named {
    fn of(headers: &HeaderMap) -> Named {
        Named { table: headers.get(TABLE_HEADER).cloned(), workspace: headers.get(WORKSPACE_HEADER).cloned(), key: headers.get(KEY_HEADER).cloned() }
    }

    fn addressed(&self, signal: Signal) -> Addressed<'_> {
        Addressed { signal, table: self.table.as_ref(), workspace: self.workspace.as_ref(), untold: None, key: self.key.as_ref() }
    }

    /// The workspace the request is for as far as its headers say, which is
    /// what its token has to be for: the namespace of the table named, the
    /// workspace named, or `own` when neither is. A name that is none is no
    /// workspace's, and the request is refused for the name afterwards.
    fn workspace<'a>(&'a self, own: &'a str) -> &'a str {
        match (&self.table, &self.workspace) {
            (Some(table), _) => table.to_str().map_or("", |name| name.split_once('.').map_or(DEFAULT_WORKSPACE, |(namespace, _)| namespace)),
            (None, Some(workspace)) => workspace.to_str().unwrap_or(""),
            (None, None) => own,
        }
    }
}

/// Whether a request of the kind `signal` with these headers may be taken:
/// with tokens, it bears one that may send to its workspace.
fn allowed(shard: &Shard, authorization: Option<&HeaderValue>, named: &Named, signal: Signal) -> Result<(), Refusal> {
    let Some(tokens) = &shard.tokens else { return Ok(()) };
    tokens.check(authorization.map(HeaderValue::as_bytes), Right::Send, named.workspace(shard.home(signal))).map_err(|denied| match denied {
        Denied::NoToken => Refusal(StatusCode::UNAUTHORIZED, "a token is needed: Authorization: Bearer <token>".into()),
        Denied::NotFor => Refusal(StatusCode::FORBIDDEN, "the token is not for sending to this workspace".into()),
    })
}

/// Why a request is refused whose workspace has sent what it may.
const SENT_WHAT_IT_MAY: &str = "the workspace has sent what it may for now: send again";

/// Whether the workspace a request is for may send now, by what the server
/// holds it to ([`crate::limits`]). Asked once the request is read, so that
/// its sender's connection is as it was, and before it is decompressed or
/// counted: a request refused costs the server its reading and no more.
fn may_send(shard: &Shard, named: &Named, signal: Signal) -> Result<(), crate::limits::Over> {
    let Some(limits) = &shard.limited else { return Ok(()) };
    limits.may_send(named.workspace(shard.home(signal))).inspect_err(|_| {
        shard.metrics.refused_limit.fetch_add(1, Relaxed);
    })
}

/// Why a request is refused whose table's files the store refuses.
const NOT_STORED: &str = "the store takes none of this table's files for now, and as much of them waits as may: send again";
/// The seconds its sender is told to wait: a file is tried again every five
/// at the most.
const NOT_STORED_SECS: u64 = 5;

/// Whether a request is for a table whose files the store takes, or that
/// has room for more that wait for it ([`crate::sink::Refused`]). Asked, as
/// [`may_send`] is, once the request is read and before anything of it is
/// decompressed or counted. It costs a look at one number on a server with no
/// such table.
fn stored(shard: &Shard, to: Addressed<'_>) -> bool {
    if shard.metrics.tables_refused_by_store.load(Relaxed) == 0 {
        return true;
    }
    // A thread that has had no request for the table yet knows none of it,
    // and takes this one.
    let refused = shard.known(to).is_some_and(|lane| lane.sender.refused().no_more());
    if refused {
        shard.metrics.refused_store.fetch_add(1, Relaxed);
    }
    !refused
}

/// Why a request is refused whose table is too far behind.
const BEHIND: &str = "too many rows of this table wait for the merges of its old files: send again";
/// The seconds its sender is told to wait: a merge that ends or begins is
/// what lets it send again, and one takes seconds or minutes.
const BEHIND_SECS: u64 = 5;
/// How long a request waits for such a table where it may wait for room for
/// as long as it takes (`--max-wait-secs 0`): what one waits at the most
/// where nothing is said.
const BEHIND_WAIT: Duration = Duration::from_secs(4);

/// Whether a request is for a table that the server keeps up with, near
/// enough, by the rows that wait for merges of old files and for folds
/// ([`crate::behind`]). One that is not is waited for as room is, for as long
/// as a request may wait ([`ServeArgs::max_wait_secs`]), and where that is
/// for as long as it takes for [`BEHIND_WAIT`]: there is room in seconds, and
/// this may take hours. Asked where [`stored`] is, and it too costs a look
/// at one number on a server with no such table.
async fn keeps_up(shard: &Shard, to: Addressed<'_>) -> bool {
    if shard.metrics.tables_refused_behind.load(Relaxed) == 0 {
        return true;
    }
    // The table's lane is not held meanwhile: the table may be closed.
    let Some(behind) = shard.known(to).and_then(|lane| lane.sender.behind().cloned()) else { return true };
    let until = tokio::time::Instant::now() + shard.max_wait.unwrap_or(BEHIND_WAIT);
    let takes = within(Some(until), behind.takes()).await.is_ok();
    if !takes {
        shard.metrics.refused_behind.fetch_add(1, Relaxed);
    }
    takes
}

/// What a request sent over HTTP is answered when its workspace has sent
/// what it may: 429, and in Retry-After the seconds until the workspace
/// has something left again, a minute at most.
fn refused_limit(json: bool, over: crate::limits::Over) -> Response<RespBody> {
    told_to_wait(json, SENT_WHAT_IT_MAY, over.seconds.ceil().clamp(1.0, 60.0) as u64)
}

/// 429, why, and in Retry-After how many seconds to wait.
fn told_to_wait(json: bool, why: &'static str, seconds: u64) -> Response<RespBody> {
    let mut resp = match json {
        true => refused_json(StatusCode::TOO_MANY_REQUESTS, why),
        false => refused(StatusCode::TOO_MANY_REQUESTS, why),
    };
    resp.headers_mut().insert("retry-after", HeaderValue::from(seconds));
    resp
}

/// The file in a table's directory of the log that says which kind of
/// telemetry the log's requests are: what a server that finds rows left in
/// the log of a table nobody made yet has to know to make it.
const LOG_KIND_FILE: &str = "kind";

fn keep_log_kind(wal_dir: &std::path::Path, signal: Signal) -> Result<()> {
    let path = wal_dir.join(LOG_KIND_FILE);
    if std::fs::read_to_string(&path).is_ok_and(|kept| kept.trim() == signal.table()) {
        return Ok(());
    }
    std::fs::create_dir_all(wal_dir).with_context(|| format!("create {}", wal_dir.display()))?;
    let mut file = std::fs::File::create(&path).with_context(|| format!("create {}", path.display()))?;
    std::io::Write::write_all(&mut file, signal.table().as_bytes()).with_context(|| format!("write {}", path.display()))?;
    file.sync_all().with_context(|| format!("sync {}", path.display()))?;
    std::fs::File::open(wal_dir).and_then(|dir| dir.sync_all()).with_context(|| format!("sync {}", wal_dir.display()))?;
    Ok(())
}

/// The kind of telemetry that the log in `wal_dir` says its requests
/// are, and `None` where it does not say: the file is not there, as in a
/// log from before logs said so. A file that is there and does not read,
/// or names no kind, is an error that names it, and not a log that does
/// not say. Taken for one, the log of a table that nobody had made would
/// be read as the kind of whoever opens the table, which is the server's
/// own at a look and a request's: the table made for that kind, the
/// log's requests put into it as rows of that kind, and the log's files
/// let go of once those were committed.
fn log_kind(wal_dir: &std::path::Path) -> Result<Option<Signal>> {
    let path = wal_dir.join(LOG_KIND_FILE);
    let kept = match std::fs::read_to_string(&path) {
        Ok(kept) => kept,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => anyhow::bail!("the kind of telemetry in the log could not be read from {}, and no other kind is taken in its place, as which the requests of a table that nobody has made yet would be read into a table of another kind than theirs (write the kind that was sent to the table into the file: logs, traces or metrics): {err}", path.display()),
    };
    match Signal::named(kept.trim()) {
        Some(signal) => Ok(Some(signal)),
        None => anyhow::bail!("{} names no kind of telemetry in the {} bytes it holds, and no other kind is taken in its place, as which the requests of a table that nobody has made yet would be read into a table of another kind than theirs (write the kind that was sent to the table into the file: logs, traces or metrics)", path.display(), kept.len()),
    }
}

/// One table that requests name.
struct OpenTable {
    engine: std::sync::Mutex<Option<Engine>>,
    /// The shape the table was made in.
    shape: crate::batch::Shape,
    wal_dir: Option<PathBuf>,
    /// For each ingest thread, its lane once it has had a request for the table.
    lanes: Vec<std::sync::Mutex<Option<Arc<Lane>>>>,
    /// When a request last named the table, in unix milliseconds.
    used: Arc<AtomicU64>,
    /// What the table has taken, which the server keeps by the table's name.
    taken: Arc<Taken>,
    /// The workspace the table is in.
    workspace: Arc<str>,
    /// What the keys of the table's requests are made with.
    seed: u64,
    /// Set once the table is being closed: no thread is given a lane of it.
    closing: AtomicBool,
}

impl OpenTable {
    /// Whether the store refuses the table's files, or its senders are told
    /// to send again for how far behind it is.
    fn refused(&self) -> bool {
        self.lanes.iter().any(|lane| lane.lock().expect("a table's lanes").as_ref().is_some_and(|lane| lane.sender.refused().is() || lane.sender.behind().is_some_and(|behind| behind.refuses())))
    }

    /// Whether its catalog names an older version than this server has.
    fn is_set_back(&self) -> bool {
        self.engine.lock().expect("a table's engine").as_ref().is_some_and(Engine::is_set_back)
    }
}

/// A table that requests name, as the server has it: open, being opened
/// for the first request that named it, or being closed for want of
/// requests. A request that names one being opened or closed waits that
/// out; one that names another table does not.
enum Slot {
    Open(Arc<OpenTable>),
    Opening(watch::Receiver<bool>),
    Closing(watch::Receiver<bool>),
}

/// What the thread that closes tables is told.
#[derive(Default)]
struct Told {
    /// The server is leaving.
    leaving: bool,
    /// A request named a table more than the server may have open.
    room_wanted: bool,
}

/// The tables that requests name, beside the server's own.
struct Tables {
    root: SinkSpec,
    /// The server's own settings, which every table is made with.
    template: EngineArgs,
    wal: Option<(PathBuf, WalSync)>,
    /// Whether the opening of a table stops at damage in its log
    /// (`--wal-stop-at-damage`).
    stop_at_damage: bool,
    /// Whether a table's commits stop at another's record of its log
    /// (`--wal-stop-at-another-record`).
    stop_at_another: bool,
    /// What a frame found in a table's log, and not followed, is held to.
    most: crate::wal::Most,
    /// The log writer thread of each ingest thread, where there is a log:
    /// it writes the logs of all the tables that thread takes requests for.
    wal_threads: Vec<WalThread>,
    /// The requests the server remembers, if it remembers any.
    seen: Option<Arc<crate::seen::Seen>>,
    max: usize,
    threads: usize,
    metrics: Arc<Metrics>,
    /// What the tables have together, the server's own among them.
    shared: Shared,
    /// The tables by name. Held for a look or a change and never while a
    /// table is opened or closed, which takes as long as the store and the
    /// catalog do: a table being opened has a slot that says so, so that
    /// two requests naming a new table open it once.
    open: Mutex<HashMap<String, Slot>>,
    /// What each table has taken since the server started, by its name.
    taken: std::sync::Mutex<std::collections::BTreeMap<String, Arc<Taken>>>,
    /// How long a table goes without a request before it is closed, if it
    /// ever is, and how long before it gives way to another when the
    /// server has as many open as it may.
    idle: Option<Duration>,
    evict: Duration,
    /// Whether a request that names a table that is not there makes it,
    /// and when it does not, what was found of a name and when: a name
    /// that is not a table's is asked after once in a few seconds, however
    /// many requests carry it.
    make: bool,
    asked: std::sync::Mutex<HashMap<String, (FoundOf, Instant)>>,
    /// When it was last said of a table that it is not opened.
    said_shut: std::sync::Mutex<HashMap<String, Instant>>,
    /// The thread that closes tables, and what it is told.
    told: std::sync::Mutex<Told>,
    wake: std::sync::Condvar,
    closer: std::sync::Mutex<Option<std::thread::JoinHandle<()>>>,
    /// Whether the server says it is ready ([`Tables::make_ready`]).
    ready: AtomicBool,
    /// Where the server stops at damage (`--wal-stop-at-damage`): the
    /// tables whose log was found damaged when the table was opened
    /// ([`crate::wal::Damaged`]), each with what was said of it. A log is
    /// no better the next time it is read: such a table is not opened
    /// again, nor its log read again, by this run of the server.
    damaged: std::sync::Mutex<HashMap<String, String>>,
    /// The tables with rows left in the log that a look after the start
    /// could not open ([`Tables::reopen`]): each is left alone for a
    /// while, twice as long after each look that fails for a reason of
    /// the table's own, before it is tried again.
    unopened: std::sync::Mutex<HashMap<String, Unopened>>,
}

/// Whether a table's opening failed for no reason of the table's own: the
/// catalog was away ([`crate::catalog::away`]), or the store did not
/// answer, or answered that it could not, as far as the failure says so
/// (the store's own error of no other kind, anywhere among its causes). A
/// table that is not there, or one the store refuses to whoever asks, is
/// the table's own. Nor is it the table's own that a directory of its
/// log could not be listed ([`NotListed`]).
fn not_its_own(err: &anyhow::Error) -> bool {
    err.downcast_ref::<NotListed>().is_some() || crate::catalog::away(err) || err.chain().any(|cause| matches!(cause.downcast_ref::<object_store::Error>(), Some(object_store::Error::Generic { .. })))
}

/// What a look says after the table it names, where the directories of
/// other tables' logs could not be listed: how many of them there are.
/// Such a table has no line of its own, its reason being none of its
/// own ([`Tables::unsaid`]), and a look names one table: without the
/// number nobody would know of the others until the first was seen to.
/// Nothing where there is none.
fn others_not_listed(others: usize) -> String {
    match others {
        0 => String::new(),
        1 => "; and the directory of 1 other table's log could not be listed".to_string(),
        _ => format!("; and the directories of {others} other tables' logs could not be listed"),
    }
}

/// Whether a file of a log (`.wal`) lies under `dir`, the directory of
/// one table's log. Every directory under it is listed, and one that
/// cannot be, or something in one that cannot be looked at, is an error
/// that names it: a table whose log could not be looked for is not a
/// table without one. Only what is not there holds nothing: a directory
/// taken away since it was listed, or `dir` where it is no directory.
fn holds_log(dir: &std::path::Path) -> Result<bool, NotListed> {
    use std::io::ErrorKind::{NotADirectory, NotFound};
    let is_log = |path: &std::path::Path| path.extension().is_some_and(|e| e == "wal");
    let mut found = false;
    let mut dirs = vec![dir.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        let not_listed = |err: std::io::Error| NotListed(format!("the directory {} of the log could not be listed: {err}", dir.display()));
        let entries = match std::fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(err) if matches!(err.kind(), NotFound | NotADirectory) => continue,
            Err(err) => return Err(not_listed(err)),
        };
        for entry in entries {
            let path = entry.map_err(not_listed)?.path();
            match std::fs::metadata(&path) {
                Ok(of) if of.is_dir() => dirs.push(path),
                Ok(_) => found |= is_log(&path),
                // Gone since it was listed: by its name, as before.
                Err(err) if err.kind() == NotFound => found |= is_log(&path),
                Err(err) => return Err(NotListed(format!("{} in the log could not be looked at: {err}", path.display()))),
            }
        }
    }
    Ok(found)
}

/// The tables whose opening fails as it does with the catalog away, for
/// the tests of a look while it is.
#[cfg(test)]
static CATALOG_AWAY_FOR: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());

/// The tables whose opening fails at its first line, for a reason of the
/// table's own: for the tests of a look that goes on past a table it
/// cannot open. Such a table has failed before another's opening has got
/// anywhere, however fast the machine. Each by the directory of its
/// server's log and its name: a test's own, so that no other test's
/// table of that name fails by it.
#[cfg(test)]
static OPENING_FAILS_FOR: std::sync::Mutex<Vec<(PathBuf, String)>> = std::sync::Mutex::new(Vec::new());

/// The servers, each by the directory of its log, that find the catalog
/// away where they ask it before they say they are ready: for the tests
/// of what a server does while it waits for the catalog.
#[cfg(test)]
static CATALOG_UNREACHED_AT: std::sync::Mutex<Vec<PathBuf>> = std::sync::Mutex::new(Vec::new());

/// The servers, by the directories of their logs, whose openings made to
/// fail ([`OPENING_FAILS_FOR`]) say so at this length in bytes: for the
/// tests of what is said and kept of a failure that says much.
#[cfg(test)]
static OPENING_FAILS_AT_LENGTH: std::sync::Mutex<Vec<(PathBuf, usize)>> = std::sync::Mutex::new(Vec::new());

/// What the looks said of the tables they could not open
/// ([`Tables::unsaid`]), each line by the directory of its server's log:
/// for the tests of what is said of each table, and how often.
#[cfg(test)]
static SAID_OF_UNOPENED: std::sync::Mutex<Vec<(PathBuf, String)>> = std::sync::Mutex::new(Vec::new());

/// The most bytes of one reason that are said and kept. A failure says
/// whatever it was given to say, and a store's refusal carries the whole
/// of what the store answered with.
const REASON_MOST: usize = 4 << 10;

/// What a reason that was cut ends in. It does not say how much was cut:
/// one reason is told from another by what is kept of it, and two
/// failures alike in that are one, whatever their lengths.
const CUT: &str = " ... (more of this was cut)";

/// A failure whose words are held to a size already ([`reason`]): what a
/// look later than the start gives back of a table it could not open,
/// which is what was kept of the table's failure under the words that
/// say which table. [`reason`] gives those words back as they are: what
/// was cut once is not cut again for the words before it.
#[derive(Debug)]
struct Held(String);

impl std::fmt::Display for Held {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Held {}

/// What `err` says, in [`REASON_MOST`] bytes at the most and in no more
/// memory than that ([`held`]). This is what is said of a failure to
/// open a table, what is kept of it, and what one reason is told from
/// another by. A [`Held`] is given back as it is: what was kept of a
/// failure, which is within the size, and before it the words that say
/// which table, which are over the size by their own length and the
/// table's name, as are the words after it that say how many other
/// tables' directories could not be listed ([`others_not_listed`]).
fn reason(err: &anyhow::Error) -> String {
    match err.downcast_ref::<Held>() {
        // Only where the held words are the error's own. Under words put
        // over them they are found as well, and those words are not to
        // be dropped: such an error is said whole, as any other is.
        Some(Held(said)) if err.chain().len() == 1 => said.clone(),
        _ => held(&format!("{err:#}")),
    }
}

/// What a start says where the catalog is away for the tables with rows
/// left in the log: why, as a look says a reason ([`reason`]).
fn away_at_start(err: &anyhow::Error) -> String {
    format!("the catalog is away, and the tables with rows left in the log are opened when it is back: {}", reason(err))
}

/// `whole` in [`REASON_MOST`] bytes at the most, [`CUT`] among them
/// where its end was cut, which is where a character ends: so what was
/// cut once is not cut again. On one line: a control character, a
/// line's end among them, is a space, and so is either of the two
/// separators of lines and of paragraphs that are none (U+2028, U+2029),
/// whatever a store answered with. And in a place of its own that is no larger than it
/// is long: a failure that says a MiB is formatted whole, and what is
/// kept for each table is not to hold that MiB.
fn held(whole: &str) -> String {
    let mut cut = whole.len();
    if cut > REASON_MOST {
        cut = REASON_MOST - CUT.len();
        while !whole.is_char_boundary(cut) {
            cut -= 1;
        }
    }
    let end = if cut < whole.len() { CUT } else { "" };
    let mut kept = String::with_capacity(cut + end.len());
    kept.extend(whole[..cut].chars().map(|c| if c.is_control() || matches!(c, '\u{2028}' | '\u{2029}') { ' ' } else { c }));
    kept.push_str(end);
    kept
}

/// What was found of a name that a request gave.
#[derive(Clone, Copy)]
enum FoundOf {
    Table,
    Nothing,
    /// A table that is not opened: its files lie at its place and the catalog
    /// does not have it ([`crate::iceberg::NotInCatalog`]), or names an older
    /// version of it than was made ([`crate::iceberg::SetBack`]).
    Shut,
}

/// A table that a look at the log's tables could not open.
struct Unopened {
    /// How many looks in a row could not, for a reason of the table's own.
    failures: u32,
    /// No look tries it again before this.
    not_before: Instant,
    /// What the last one said ([`reason`]).
    said: String,
    /// Whether that was a reason of the table's own, and not that the
    /// catalog was away or the store did not answer.
    own: bool,
    /// What a line of the server's last said of this table
    /// ([`Tables::unsaid`]). Kept apart from what the last look found:
    /// a failure for the catalog's sake between two of the table's own
    /// does not have the table said again.
    told: Option<String>,
}

/// How long a table that could not be opened is left alone after the
/// first look that failed: a second, as the guide says.
const AFTER_UNOPENED_FIRST: Duration = Duration::from_secs(1);

/// The same as the looks go by it, which is shorter under test.
const AFTER_UNOPENED: Duration = if cfg!(test) { Duration::from_millis(50) } else { AFTER_UNOPENED_FIRST };

/// The longest a table that could not be opened is left alone: half a
/// minute, as the guide says. The server's own, and not what a merge
/// that fails waits at the most ([`crate::merger::AFTER_FAILURES_MOST`]),
/// which is minutes: a table left alone has acknowledged rows in the
/// log, and the server is not ready while it is.
const AFTER_UNOPENED_MOST: Duration = Duration::from_secs(30);

/// How long a table is left alone after the look that was its
/// `failures`th in a row to fail for a reason of the table's own, where
/// the first wait is `first`: twice as long after each, up to
/// [`AFTER_UNOPENED_MOST`]. One that has failed for no reason of its own
/// only is left alone for `first`.
fn left_alone_for(failures: u32, first: Duration) -> Duration {
    first.saturating_mul(1 << failures.saturating_sub(1).min(16)).min(AFTER_UNOPENED_MOST)
}

/// What a server that is not ready yet has said of why
/// ([`Tables::make_ready`]). A reason is said when it is not the one last
/// said, and what is said is held to a size: the second line may come at
/// the pass after the first, the third a second after the second at the
/// soonest, and each one more after a wait twice as long, up to a
/// minute. So a reason that stays is said within a minute of its coming,
/// whatever came and went before it, and reasons that take turns at
/// every pass, as the two of a table that is tried and then left alone
/// for a while, are a line a minute between them in the end.
#[derive(Default)]
struct Unready {
    /// The reason last said, and when it was said.
    said: Option<(String, Instant)>,
    /// No other is said sooner after that.
    wait: Duration,
}

impl Unready {
    /// The longest wait between two lines.
    const WAIT_MOST: Duration = Duration::from_secs(60);

    /// Whether `why` is said at `now`. It is then the reason last said.
    fn says(&mut self, why: &str, now: Instant) -> bool {
        if let Some((last, at)) = &self.said {
            if last.as_str() == why || now.saturating_duration_since(*at) < self.wait {
                return false;
            }
            self.wait = (self.wait * 2).clamp(Duration::from_secs(1), Self::WAIT_MOST);
        }
        self.said = Some((why.to_string(), now));
        true
    }
}

impl Tables {
    /// Where the log of the table `name` is kept, under the server's own.
    fn wal_dir(&self, name: &TableName) -> Option<PathBuf> {
        self.wal.as_ref().map(|(dir, _)| dir.join("tables").join(name.to_string()))
    }

    /// The server's settings for the table `name` under its root.
    fn settings(&self, name: &TableName) -> EngineArgs {
        let mut args = self.template.clone();
        args.sink = self.root.child(&format!("{}/{}", name.namespace, name.table));
        args.catalog_table = Some(name.to_string());
        args
    }

    /// What the table `name` is written with: the server's settings, with
    /// the shape, the division and the indexes the table was made with. One
    /// that is not there yet is made for the kind of telemetry that asks for
    /// it, or for the kind of the rows in its log where the log holds any
    /// ([`Tables::kind_in_log`]): in the server's own shape if that is of
    /// the kind, and otherwise in the kind's shape with the indexes a table
    /// of it has by default. As [`Tables::start`], not for an ingest
    /// thread's own time.
    fn settings_as_made(&self, name: &TableName, signal: Signal) -> Result<EngineArgs> {
        let mut args = self.settings(name);
        let made = match args.table_store()? {
            Some(store) => tokio::runtime::Builder::new_current_thread().enable_all().build()?.block_on(crate::iceberg::Table::made_as(&store))?,
            None => None,
        };
        match made {
            Some(made) => {
                // The server's own list of indexes is for tables of its own shape.
                if made.shape != args.shape {
                    args.index = None;
                }
                args.shape = made.shape;
                args.partition = made.partition;
                if made.index.is_some() {
                    args.index = made.index;
                }
            }
            None => {
                // The rows in its log come before whoever asks for it.
                let signal = self.kind_in_log(name)?.unwrap_or(signal);
                if args.shape.signal() != signal {
                    args.shape = signal.shape();
                    args.index = None;
                }
            }
        }
        Ok(args)
    }

    /// The kind of telemetry of the rows that the log of the table `name`
    /// holds, where the log holds a segment and says: what a table that
    /// nobody has made is made as, whoever opens it, a look or a request
    /// of another kind. Were it for the request to say, the log would be
    /// read as rows of the request's kind and told that kind. `None` for
    /// a log without a segment, which holds no row and is told its kind
    /// anew, and for one that does not say. A log whose directory cannot
    /// be listed is not one without a segment, and a `kind` that is there
    /// and does not read is an error ([`log_kind`]).
    ///
    /// The asking is wider than the reading. It goes by any file named
    /// `.wal` at any depth under the table's directory of the log
    /// ([`holds_log`], which is what a look goes by), and the reading by
    /// the segments in the directories of the ingest threads
    /// ([`crate::wal::left`]). Every file that is read is one that is
    /// asked after, so no row is read as another kind than its log says.
    /// The other way a stray file of that name, from which nothing is
    /// read, has a table that is not made made as `kind` says, and not
    /// opened where `kind` does not read, with no row at stake. One rule
    /// for both would have a look open such a table as the server's own
    /// kind, over a `kind` that reads, where it goes by the file today.
    fn kind_in_log(&self, name: &TableName) -> Result<Option<Signal>> {
        match self.wal_dir(name) {
            Some(dir) if holds_log(&dir).map_err(anyhow::Error::new)? => log_kind(&dir),
            _ => Ok(None),
        }
    }

    /// Whether the table `name` is there: in the catalog, or under the
    /// root when no catalog keeps the tables. With what is to be said where
    /// the catalog does not have it and its files are there. As
    /// [`Tables::start`], not for an ingest thread's own time.
    fn there(&self, name: &TableName) -> Result<(bool, Option<crate::iceberg::NotInCatalog>)> {
        let args = self.settings(name);
        // A directory is made for a store that is opened: none for a name
        // that is no table's.
        if matches!(&args.sink, SinkSpec::Local(dir) if !dir.is_dir()) {
            return Ok((false, None));
        }
        let Some(store) = args.table_store()? else { return Ok((false, None)) };
        tokio::runtime::Builder::new_current_thread().enable_all().build()?.block_on(async {
            Ok(match crate::iceberg::Table::exists(&store).await? {
                true => (true, None),
                false => (false, crate::iceberg::Table::not_in_catalog(&store).await?),
            })
        })
    }

    /// What is known of whether `key` is a table's name, asking if it has
    /// not been asked in the last few seconds. Called with the tables held.
    async fn known(self: &Arc<Self>, name: &TableName, key: &str) -> Result<FoundOf> {
        if let Some(named) = self.found_of(key) {
            return Ok(named);
        }
        // What takes a listing to find is looked for by one request at a time: the others go by what was found before.
        if let Some((FoundOf::Shut, at)) = self.asked.lock().expect("the names asked after").get_mut(key) {
            *at = Instant::now();
        }
        let (tables, named) = (self.clone(), name.clone());
        Ok(match tokio::task::spawn_blocking(move || tables.there(&named)).await?? {
            (_, Some(old)) => self.shut(key, &old),
            (true, None) => self.found(key, FoundOf::Table),
            (false, None) => self.found(key, FoundOf::Nothing),
        })
    }

    /// How long what was found of a name is gone by.
    const FOUND_FOR: Duration = Duration::from_secs(5);

    /// What was found of the name `key` in the last few seconds.
    fn found_of(&self, key: &str) -> Option<FoundOf> {
        self.asked.lock().expect("the names asked after").get(key).filter(|(_, at)| at.elapsed() < Self::FOUND_FOR).map(|(named, _)| *named)
    }

    fn found(&self, key: &str, named: FoundOf) -> FoundOf {
        let mut asked = self.asked.lock().expect("the names asked after");
        // Names that are no table's cost nothing to make up.
        if asked.len() >= 1024 {
            asked.retain(|_, (_, at)| at.elapsed() < Self::FOUND_FOR);
            if asked.len() >= 1024 {
                asked.clear();
            }
        }
        asked.insert(key.to_string(), (named, Instant::now()));
        named
    }

    /// The table `key` is not opened, for what `why` says: said, and then once
    /// a minute for as long as requests name it.
    fn shut(&self, key: &str, why: &dyn std::fmt::Display) -> FoundOf {
        let mut said = self.said_shut.lock().expect("the tables said not to be opened");
        said.retain(|_, at| at.elapsed() < Duration::from_secs(60));
        if !said.contains_key(key) {
            let line = format!("the table {key} is not opened, and requests for it are answered 503: {why}");
            #[cfg(test)]
            if let Some((dir, _)) = &self.wal {
                SAID_OF_UNOPENED.lock().expect("what the looks said").push((dir.clone(), line.clone()));
            }
            eprintln!("{line}");
            said.insert(key.to_string(), Instant::now());
        }
        self.found(key, FoundOf::Shut)
    }

    /// Open the table `name`, making it if it is new, and read into it what
    /// an earlier run left of it in the log. Takes as long as the store and
    /// the catalog take to answer: not for an ingest thread's own time.
    fn start(&self, name: &TableName, signal: Signal) -> Result<OpenTable> {
        if let Some(said) = self.damaged.lock().expect("the logs found damaged").get(&name.to_string()) {
            anyhow::bail!("{said}");
        }
        #[cfg(test)]
        if CATALOG_AWAY_FOR.lock().expect("the tables made to find the catalog away").iter().any(|table| table == &name.to_string()) {
            return Err(anyhow::Error::new(crate::catalog::Away::said("the catalog was made to be away")).context(format!("ask the catalog for the table {name}")));
        }
        #[cfg(test)]
        if let Some((dir, _)) = &self.wal {
            if OPENING_FAILS_FOR.lock().expect("the tables whose opening is made to fail").iter().any(|(log, table)| log == dir && table == &name.to_string()) {
                let bytes = OPENING_FAILS_AT_LENGTH.lock().expect("the servers whose failures say much").iter().find(|(log, _)| log == dir).map_or(0, |(_, bytes)| *bytes);
                anyhow::bail!("the opening of the table {name} was made to fail{}", " and says so at length".repeat(bytes / 22));
            }
        }
        let args = self.settings_as_made(name, signal)?;
        let wal_dir = self.wal_dir(name);
        let log = match &wal_dir {
            Some(dir) => {
                // Before any request is in the log: see [`LOG_KIND_FILE`].
                keep_log_kind(dir, args.shape.signal())?;
                Some(crate::wal::log_name(dir)?)
            }
            None => None,
        };
        // The table's counters are there before its engine is, which counts
        // into them what it mends, in what the log holds of an earlier run
        // too.
        let taken = self.taken.lock().expect("the tables' counters").entry(name.to_string()).or_default().clone();
        // By the name of its log, which is this server's and this table's
        // alone and which no sender knows.
        let seed = crate::seen::seed(log.as_deref().unwrap_or(&name.to_string()));
        let log = log.zip(wal_dir.clone()).map(|(name, dir)| Log { name, dir, stop_at_another: self.stop_at_another });
        let engine = Engine::start_shared(&args, self.metrics.clone(), log, Some(&self.shared), Some(taken.mended.clone()))?;
        if let (Some(dir), Some((root, _))) = (&wal_dir, &self.wal) {
            let at_damage = crate::wal::AtDamage { stop: self.stop_at_damage, root: root.clone(), most: self.most };
            if let Err(err) = replay(&engine, dir, args.shape, &self.metrics, self.seen.as_deref(), &at_damage) {
                if err.downcast_ref::<crate::wal::Damaged>().is_some() {
                    // Counted as a file found damaged, once: the table is
                    // not opened again by this run, nor its log read. Its
                    // bytes are not: nothing was left out of a file that
                    // nothing was replayed of.
                    if self.damaged.lock().expect("the logs found damaged").insert(name.to_string(), reason(&err)).is_none() {
                        self.metrics.wal_damaged_files.fetch_add(1, Relaxed);
                    }
                }
                // The files read before the one that failed were handed to
                // the engine, and an engine that is let go of commits what
                // it was handed, behind whoever let go of it. The next
                // opening of this table would find those files in the log
                // still, named by no commit yet, and read their rows in a
                // second time. So the engine is seen out here: what it
                // was handed is committed, and its files are let go of,
                // before the table can be opened again.
                if let Err(late) = engine.shutdown() {
                    eprintln!("the table {name}: what was read of its log before it could not be read on was not committed, and is read again when the table is next opened: {late:#}");
                }
                return Err(err);
            }
        }
        Ok(OpenTable {
            engine: std::sync::Mutex::new(Some(engine)),
            shape: args.shape,
            wal_dir,
            lanes: (0..self.threads).map(|_| std::sync::Mutex::new(None)).collect(),
            used: Arc::new(AtomicU64::new(unix_ms())),
            taken,
            workspace: Arc::from(name.namespace.as_str()),
            seed,
            closing: AtomicBool::new(false),
        })
    }

    /// The tables an earlier run left rows of in the log, opened before any
    /// request is taken: their rows were acknowledged, and wait for nobody
    /// to name the table again. With the catalog away a table cannot be
    /// opened, and this is done again when it is back
    /// ([`Tables::make_ready`]): those a request has opened by then, which
    /// reads what the log holds of them all the same, are left as they are.
    ///
    /// `starting` at the server's start: each table is said, and the first
    /// that cannot be opened ends the opening, since the start ends with
    /// it. Later the server stays, and a table that cannot be opened,
    /// whatever the reason, does not keep the others' logs from being
    /// read: their rows were acknowledged as well, and wait for nobody to
    /// name them. Such a table is left alone for a while before a later
    /// look tries it again, twice as long after each that fails and up to
    /// half a minute ([`Unopened`]): an opening that fails for a lasting
    /// reason starts an engine and sees it out again, with every table's
    /// opening waiting behind it. Not so one that failed because the
    /// catalog was away or the store did not answer ([`not_its_own`]):
    /// that is no reason of the table's, the look exists for it, and such
    /// a failure does not lengthen the table's wait, however often it
    /// comes: the first wait, or what failures of the table's own had
    /// brought it to. A failure is given back either way, of
    /// a table tried or of one left alone, so the server is not said to
    /// be ready while a table's acknowledged rows wait in the log. Nor is
    /// it while a request is opening such a table: that opening reads the
    /// table's log, and may fail. Nor while such a table is being closed
    /// for want of requests: the close commits its last rows, and where
    /// it fails they are in the log with the table in nobody's hands. The
    /// tables are taken in the order of their names.
    fn reopen(&self, starting: bool) -> Result<()> {
        self.reopen_by(starting, &Instant::now)
    }

    /// [`Tables::reopen`], by a clock: the time is `clock`'s where the
    /// look begins and where it has tried its tables, which is where the
    /// wait of one that could not be opened begins.
    fn reopen_by(&self, starting: bool, clock: &dyn Fn() -> Instant) -> Result<()> {
        let Some((dir, _)) = &self.wal else { return Ok(()) };
        let tables_dir = dir.join("tables");
        let entries = match std::fs::read_dir(&tables_dir) {
            Ok(entries) => entries,
            // It is not there: no table has a log here, none is left to
            // open, and none is remembered as one that could not be.
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                self.unopened.lock().expect("the tables not opened").clear();
                return Ok(());
            }
            // It could not be listed, which is not the same: rows may be
            // left in the logs under it. The look fails and says so, and
            // a start ends there; nothing is forgotten, and the next look
            // lists again.
            Err(err) => return Err(NotListed(format!("the directory {} of the tables' logs could not be listed, and whether rows are left in it is not known: {err}", tables_dir.display())).into()),
        };
        let mut open = self.open.blocking_lock();
        if self.told.lock().expect("the closer of tables").leaving {
            return Ok(());
        }
        let mut left: Vec<TableName> = Vec::new();
        // Those left alone by this look, and what was last said of each.
        let mut waiting: Vec<(String, String)> = Vec::new();
        // Those whose directories could not be listed, and why.
        let mut unlisted: Vec<(String, NotListed)> = Vec::new();
        // Those a request is opening, and those being closed.
        let (mut opening, mut closing): (Vec<String>, Vec<String>) = (Vec::new(), Vec::new());
        let mut unopened = self.unopened.lock().expect("the tables not opened");
        let now = clock();
        for entry in entries {
            let path = entry.map_err(|err| NotListed(format!("the directory {} of the tables' logs could not be read to its end, and whether rows are left in it is not known: {err}", tables_dir.display())))?.path();
            let Some(name) = path.file_name().and_then(|name| name.to_str()).and_then(|name| TableName::parse(name).ok()) else { continue };
            let slot = open.get(&name.to_string());
            if matches!(slot, Some(Slot::Open(_) | Slot::Closing(_))) {
                // It was opened, whatever a look found of it before.
                unopened.remove(&name.to_string());
            }
            if matches!(slot, Some(Slot::Open(_))) {
                continue;
            }
            match holds_log(&path) {
                Ok(true) => {}
                Ok(false) => continue,
                // Not a table without a log: one whose log could not be
                // looked for, which is a failure of it, and not its own.
                Err(not_listed) => {
                    unlisted.push((name.to_string(), not_listed));
                    continue;
                }
            }
            match slot {
                // Being closed, which commits its last rows, and that may
                // fail yet: its rows are in the log then, and nobody has
                // the table. Not open, and seen again at the next look.
                Some(Slot::Closing(_)) => {
                    closing.push(name.to_string());
                    continue;
                }
                // A request is opening it, which reads its log, and that
                // may fail yet: not open, and seen again at the next look.
                Some(_) => {
                    opening.push(name.to_string());
                    continue;
                }
                None => {}
            }
            if starting {
                eprintln!("the table {name} has rows left in the log: opening it");
            } else if let Some(before) = unopened.get(&name.to_string()).filter(|before| before.not_before > now) {
                waiting.push((name.to_string(), before.said.clone()));
                continue;
            }
            // The table says what it is, and for one that was never made
            // its log says which kind its rows are. A log that does not
            // say, from before logs said so, has rows of the server's own
            // kind. One whose word cannot be read has not. All of that
            // is the opening's to find, for a request as for a look
            // ([`Tables::kind_in_log`]).
            left.push(name);
        }
        // In the order of their names, whatever order the directory gave them in.
        left.sort_by_key(|name| name.to_string());
        waiting.sort();
        opening.sort();
        closing.sort();
        // A table whose log is here no longer, taken away while the
        // server runs, is forgotten: it keeps no server from being ready
        // (the look counts the logs it finds), and nothing more is said
        // of it. So nothing is remembered once a look finds every table
        // open, which is the last look. A table whose directory could
        // not be listed is none of these, and one that a request is
        // opening may be left unopened by the request yet.
        unlisted.sort_by(|a, b| a.0.cmp(&b.0));
        // A start that could not look for a table's log does not begin as
        // if the table had none: it ends there, and says which, and of how
        // many others the same is so.
        if starting && !unlisted.is_empty() {
            let (key, NotListed(said)) = unlisted.remove(0);
            return Err(anyhow::Error::new(NotListed(format!("{said}{}", others_not_listed(unlisted.len())))).context(format!("opening the table {key}")));
        }
        // A look names one table, and a table not listed has no line of
        // its own: so the look says how many of them there are besides
        // the one it names.
        let not_listed: Vec<String> = unlisted.iter().map(|(name, _)| name.clone()).collect();
        let here: std::collections::HashSet<String> =
            left.iter().map(|name| name.to_string()).chain(waiting.iter().map(|(name, _)| name.clone())).chain(opening.iter().cloned()).chain(unlisted.iter().map(|(name, _)| name.clone())).collect();
        unopened.retain(|key, _| here.contains(key));
        // A few at once, as long as each can be: a server that was writing
        // hundreds of tables is not ready until all of them are open.
        let (next, failed) = (AtomicUsize::new(0), AtomicBool::new(false));
        let started = std::sync::Mutex::new(Vec::new());
        let (threads, ended) = (left.len().min(AT_ONCE), AtomicUsize::new(0));
        std::thread::scope(|scope| {
            // A start says how far it is now and then: it does not listen
            // until every table's log is read back.
            if starting && !left.is_empty() {
                let (all, opened) = (left.len(), || (ended.load(Relaxed) < threads).then(|| started.lock().expect("the tables opened").len()));
                scope.spawn(move || say_while_opening(all, SAY_OPENING_EVERY, opened, |line| eprintln!("{line}")));
            }
            for _ in 0..threads {
                scope.spawn(|| {
                    // Counted as it ends, however it ends.
                    struct Ends<'a>(&'a AtomicUsize);
                    impl Drop for Ends<'_> {
                        fn drop(&mut self) {
                            self.0.fetch_add(1, Relaxed);
                        }
                    }
                    let _ends = Ends(&ended);
                    while !failed.load(Relaxed) {
                        let Some(name) = left.get(next.fetch_add(1, Relaxed)) else { break };
                        // As a request of the server's own kind would
                        // open it: what the table is, or what the rows
                        // in its log are, comes before that kind.
                        let table = self.start(name, self.template.shape.signal());
                        // At the start the first that fails ends the
                        // opening. Later the look goes on to the others.
                        failed.fetch_or(table.is_err() && starting, Relaxed);
                        started.lock().expect("the tables opened").push((name.to_string(), table));
                    }
                });
            }
        });
        let mut first = Ok(());
        let mut started = started.into_inner().expect("the tables opened");
        // Each table whose directory could not be listed has failed as
        // one whose opening did, for no reason of its own.
        started.extend(unlisted.into_iter().map(|(key, not_listed)| (key, Err(anyhow::Error::new(not_listed)))));
        started.sort_by(|a, b| a.0.cmp(&b.0));
        for (key, table) in started {
            match table {
                Ok(table) => {
                    unopened.remove(&key);
                    open.insert(key, Slot::Open(Arc::new(table)));
                }
                Err(err) => {
                    // Later than the start, what is said and kept of a
                    // failure is held to a size, and cut once.
                    let why = (!starting).then(|| reason(&err));
                    if let Some(why) = &why {
                        let before = unopened.entry(key.clone()).or_insert(Unopened { failures: 0, not_before: now, said: String::new(), own: false, told: None });
                        // Longer each time for a reason of the table's
                        // own, and not for the catalog's or the store's.
                        let own = !not_its_own(&err);
                        if own {
                            before.failures = (before.failures + 1).min(16);
                        }
                        (before.not_before, before.said, before.own) = (clock() + left_alone_for(before.failures, AFTER_UNOPENED), why.clone(), own);
                    }
                    if first.is_ok() {
                        first = Err(match why {
                            Some(why) => anyhow::Error::new(Held(format!("opening the table {key}: {why}{}", others_not_listed(not_listed.iter().filter(|name| **name != key).count())))),
                            None => err.context(format!("opening the table {key}")),
                        });
                    }
                }
            }
        }
        for line in Self::unsaid(&mut unopened) {
            #[cfg(test)]
            SAID_OF_UNOPENED.lock().expect("what the looks said").push((dir.clone(), line.clone()));
            eprintln!("{line}");
        }
        if let (true, Some((key, said))) = (first.is_ok(), waiting.first()) {
            first = Err(anyhow::Error::new(Held(format!("the table {key} could not be opened, and is left alone for a while before it is tried again, twice as long after each time it fails for a reason of its own: {said}"))));
        }
        if let (true, Some(key)) = (first.is_ok(), opening.first()) {
            first = Err(anyhow::anyhow!("the table {key} has rows left in the log and is being opened for a request, which reads them: whether it was opened is seen at the next look"));
        }
        if let (true, Some(key)) = (first.is_ok(), closing.first()) {
            first = Err(anyhow::anyhow!("the table {key} has rows left in the log and is being closed for want of requests, which commits them: whether it was closed is seen at the next look"));
        }
        self.metrics.tables_open.store(open.len() as u64, Relaxed);
        first
    }

    /// What is to be said of the tables that a look could not open for
    /// reasons of their own and that no line has said yet: a line for
    /// each, and what is said of each is kept. A table is said when it
    /// first fails and when its reason is another than the one last said
    /// of it, and not at every look. The error of a look names one table, the first
    /// by its name, and so does the line a server prints of why it is
    /// not ready; a request for a table whose log is damaged is told that
    /// the server's log says where. So the log says it of each. Eight
    /// tables at a look at the most ([`crate::wal::SAID_EACH`]), in the
    /// order of their names, and then how many are left: those are said
    /// by the looks that follow, eight at each. A table not opened
    /// because the catalog was away or the store did not answer has no
    /// line: that is one reason for all of them, and the look's.
    fn unsaid(unopened: &mut HashMap<String, Unopened>) -> Vec<String> {
        let mut unsaid: Vec<(&String, &mut Unopened)> = unopened.iter_mut().filter(|(_, before)| before.own && before.told.as_deref() != Some(before.said.as_str())).collect();
        unsaid.sort_by(|a, b| a.0.cmp(b.0));
        let more = unsaid.len().saturating_sub(crate::wal::SAID_EACH);
        let mut lines = Vec::new();
        for (key, before) in unsaid.into_iter().take(crate::wal::SAID_EACH) {
            lines.push(format!("the table {key} has rows left in the log and could not be opened: {}", before.said));
            before.told = Some(before.said.clone());
        }
        if more > 0 {
            lines.push(format!("{more} tables more with rows left in the log could not be opened, each for a reason of its own: they are said at the looks after this one, eight at a look"));
        }
        lines
    }

    /// One pass at being ready ([`Tables::make_ready`]): the catalog
    /// asked, where there is one, and then a look at the tables with rows
    /// left in the log. The look is made at every pass, and not only
    /// until a look has found every table open: while a server waits for
    /// the catalog its tables are closed for want of requests, a close
    /// fails with the catalog away, and the rows it was to commit are in
    /// the log with the table in nobody's hands. And the look is made
    /// last, with nothing between it and the server's being ready: the
    /// catalog can take seconds to answer, and a close that fails in them
    /// is to be seen. With the catalog away no look is made, and none
    /// could open a table.
    ///
    /// The first pass looks as every other does, though the start has
    /// looked just before it. The catalog may take ten seconds over an
    /// answer after five over a connection, and a table gives way to
    /// another after ten without a request (`--table-evict-secs`): the
    /// start's look can open as many tables as the server may have open,
    /// a request name one more while the first pass asks the catalog, and
    /// the table that gives way fail to close. Where no table has rows
    /// left a look is a listing of the log's tables.
    fn pass(&self) -> Result<()> {
        #[cfg(test)]
        if let Some((dir, _)) = &self.wal {
            if CATALOG_UNREACHED_AT.lock().expect("the servers made to find the catalog away").iter().any(|log| log == dir) {
                return Err(anyhow::Error::new(crate::catalog::Away::said("the catalog was made to be away")));
            }
        }
        if let Some(catalog) = crate::catalog::Catalog::from_env()? {
            tokio::runtime::Builder::new_current_thread().enable_all().build()?.block_on(catalog.reached())?;
        }
        self.reopen(false)
    }

    /// What a server of several tables does before it says it is ready
    /// (`/readyz`): at one pass ([`Tables::pass`]) the catalog has
    /// answered, where there is one, and the tables an earlier run left
    /// rows of are open. A server started while the catalog is away can
    /// open no table, and every request it is sent is told to send again:
    /// it is alive, and looks again each second, and whatever sends by
    /// what is ready sends to the servers that were there before.
    fn make_ready(tables: std::sync::Weak<Tables>) {
        let mut unready = Unready::default();
        loop {
            let Some(tables) = tables.upgrade() else { return };
            if tables.told.lock().expect("the closer of tables").leaving {
                return;
            }
            let (ready, say) = tables.ready_at(&mut unready, Instant::now());
            if let Some(say) = say {
                eprintln!("{say}");
            }
            if ready {
                return;
            }
            drop(tables);
            std::thread::sleep(Duration::from_secs(1));
        }
    }

    /// One pass of [`Tables::make_ready`], made at `now`: whether the
    /// server is ready by it, and the line to print of it, if there is
    /// one. The reason of the first pass that fails is not the only one a
    /// server has. One that waited for the catalog and then finds a
    /// table's log damaged, told to stop at damage, is not ready for
    /// that, and tells a request for the table that its log says where:
    /// so a reason is said whenever it is not the one last said, as
    /// [`Unready`] holds that to a size.
    fn ready_at(&self, unready: &mut Unready, now: Instant) -> (bool, Option<String>) {
        match self.pass() {
            Ok(()) => {
                self.ready.store(true, Relaxed);
                (true, unready.said.is_some().then(|| "the catalog answers, and the tables with rows left in the log are open: ready".to_string()))
            }
            Err(err) => {
                // Held to a size, and one reason is told from another
                // by what is kept of it.
                let why = reason(&err);
                (false, unready.says(&why, now).then(|| format!("not ready, and looked at again each second: {why}")))
            }
        }
    }

    /// The lane of the ingest thread `shard` for the table `name`, which a
    /// request of the kind `signal` asks for.
    async fn lane(self: &Arc<Self>, name: &TableName, signal: Signal, shard: usize) -> Result<Arc<Lane>, Refusal> {
        const UNOPENED: Refusal = Refusal(StatusCode::SERVICE_UNAVAILABLE, Cow::Borrowed("the table could not be opened"));
        let key = name.to_string();
        loop {
            let found = {
                let open = self.open.lock().await;
                match open.get(&key) {
                    Some(Slot::Open(table)) => {
                        // With the lock held, so that it is not found
                        // open and closed for want of requests at once.
                        table.used.store(unix_ms(), Relaxed);
                        Ok(Some(table.clone()))
                    }
                    // Being opened or closed: looked for again once that
                    // is done.
                    Some(Slot::Opening(done) | Slot::Closing(done)) => Err(done.clone()),
                    None => Ok(None),
                }
            };
            let table = match found {
                Ok(Some(table)) => table,
                Err(mut done) => {
                    if done.wait_for(|done| *done).await.is_err() {
                        // Whoever was at it has gone without saying so.
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                    continue;
                }
                Ok(None) => {
                    // Not opened again, nor its log read again, for each
                    // request that names it.
                    if self.damaged.lock().expect("the logs found damaged").contains_key(&key) {
                        return Err(Refusal(StatusCode::SERVICE_UNAVAILABLE, "this table's log is damaged, and the server, told to stop at damage (--wal-stop-at-damage), has not opened the table: the server's log says where".into()));
                    }
                    // Whether requests make tables or not, none is made
                    // where the files of one lie that the catalog does not
                    // have: its senders are told to send again, and not
                    // that there is no such table, for which they would
                    // let the rows go.
                    if matches!(self.found_of(&key), Some(FoundOf::Shut)) {
                        return Err(UNOPENED);
                    }
                    // Before any table gives way to it: a name that is
                    // no table's takes no table's place.
                    if !self.make {
                        match self.known(name, &key).await {
                            Ok(FoundOf::Table) => {}
                            Ok(FoundOf::Shut) => return Err(UNOPENED),
                            Ok(FoundOf::Nothing) => return Err(Refusal(StatusCode::NOT_FOUND, "no table of that name: create it with siglake create-table, or start the server with --new-tables".into())),
                            Err(err) => {
                                eprintln!("whether there is a table {key} could not be asked: {err:#}");
                                return Err(UNOPENED);
                            }
                        }
                    }
                    let mut open = self.open.lock().await;
                    if open.contains_key(&key) {
                        // Another request named it meanwhile.
                        continue;
                    }
                    if open.len() >= self.max {
                        // The one longest without a request gives way,
                        // if it has been without one for long enough:
                        // the sender is told to send again.
                        self.tell(|told| told.room_wanted = true);
                        return Err(Refusal(StatusCode::SERVICE_UNAVAILABLE, "this server has as many tables open as it may: send again".into()));
                    }
                    let (done, opening) = watch::channel(false);
                    open.insert(key.clone(), Slot::Opening(opening));
                    self.metrics.tables_open.store(open.len() as u64, Relaxed);
                    drop(open);
                    // On a task of its own: a request whose sender has
                    // gone is dropped where it waits, and the slot must
                    // not be left saying the table is being opened.
                    let opened = tokio::spawn(self.clone().opened(name.clone(), signal, key.clone(), done));
                    match opened.await {
                        Ok(Some(table)) => table,
                        _ => return Err(UNOPENED),
                    }
                }
            };
            let mut slot = table.lanes[shard].lock().expect("a table's lanes");
            // Being closed since it was found, which only a thread that
            // stood still for as long as a table is left open would see.
            if table.closing.load(Relaxed) {
                continue;
            }
            if let Some(lane) = slot.as_ref() {
                return Ok(lane.clone());
            }
            let wal = match (&table.wal_dir, self.wal_threads.get(shard)) {
                (Some(dir), Some(thread)) => match thread.writer(dir.join(format!("shard-{shard:02}"))) {
                    Ok(wal) => Some(wal),
                    Err(err) => {
                        eprintln!("no log for the table {key}: {err:#}");
                        return Err(UNOPENED);
                    }
                },
                _ => None,
            };
            // No engine: the server is leaving.
            let Some(sender) = table.engine.lock().expect("a table's engine").as_ref().map(Engine::sender) else { return Err(UNOPENED) };
            let lane = Arc::new(Lane { state: Mutex::new(ShardState { open: None, next_id: 0 }), sender, wal, closed: AtomicBool::new(false), used: table.used.clone(), shape: table.shape, taken: table.taken.clone(), workspace: table.workspace.clone(), seed: table.seed });
            *slot = Some(lane.clone());
            return Ok(lane);
        }
    }

    /// Open the table `name`, whose slot says it is being opened, and put
    /// it there: the other tables' requests go on meanwhile, and so many
    /// tables named at once are opened at once. One that cannot be opened
    /// leaves no slot, and the next request that names it tries again.
    async fn opened(self: Arc<Self>, name: TableName, signal: Signal, key: String, done: watch::Sender<bool>) -> Option<Arc<OpenTable>> {
        let tables = self.clone();
        let started = tokio::task::spawn_blocking(move || tables.start(&name, signal)).await;
        let mut open = self.open.lock().await;
        let leaving = self.told.lock().expect("the closer of tables").leaving;
        let table = match started {
            // A server that is leaving has closed its tables or is about
            // to: what the log holds of this one is read at the next start.
            Ok(Ok(table)) if !leaving => Some(Arc::new(table)),
            Ok(Ok(_)) => None,
            Ok(Err(err)) => {
                match err.is::<crate::iceberg::NotInCatalog>() || err.is::<crate::iceberg::SetBack>() {
                    true => {
                        self.shut(&key, &format_args!("{err:#}"));
                    }
                    false => eprintln!("the table {key} could not be opened: {}", reason(&err)),
                }
                None
            }
            Err(_) => None,
        };
        match &table {
            Some(table) => {
                eprintln!("writing the table {key}");
                open.insert(key, Slot::Open(table.clone()));
            }
            None => {
                open.remove(&key);
            }
        }
        self.metrics.tables_open.store(open.len() as u64, Relaxed);
        drop(open);
        let _ = done.send(true);
        table
    }

    /// Tell the thread that closes tables something, and wake it.
    fn tell(&self, what: impl FnOnce(&mut Told)) {
        what(&mut self.told.lock().expect("the closer of tables"));
        self.wake.notify_one();
    }

    /// What the thread that closes tables does until the server leaves or
    /// the tables are gone: it looks a few times a second, and at once when
    /// a request has named a table more than the server may have open.
    fn close_idle(tables: std::sync::Weak<Tables>) {
        loop {
            let Some(tables) = tables.upgrade() else { return };
            let room_wanted = {
                let mut told = tables.told.lock().expect("the closer of tables");
                if !told.leaving && !told.room_wanted {
                    told = tables.wake.wait_timeout(told, Duration::from_millis(250)).expect("the closer of tables").0;
                }
                if told.leaving {
                    return;
                }
                std::mem::take(&mut told.room_wanted)
            };
            tables.close_due(room_wanted);
        }
    }

    /// Close the tables that have gone without a request for as long as a
    /// table is left open and, when room is wanted and there is none, the
    /// one longest without a request, if that is long enough to give way.
    fn close_due(&self, room_wanted: bool) {
        let now = unix_ms();
        let due: Vec<(String, Arc<OpenTable>, watch::Sender<bool>)> = {
            let mut open = self.open.blocking_lock();
            // Closing a table waits until the store has its files, and one is
            // closed after another: one whose files the store refuses is
            // left for when it takes them. And one whose senders are told to
            // send again, which names no request as its last, is left to
            // its merges, which its close would end where they are. Nor one
            // to which nothing is committed for now: what its log holds goes
            // into it once that is over, whether a request names it by then
            // or not, and without a log its close would wait for that.
            let mut without: Vec<(u64, String)> = open
                .iter()
                .filter_map(|(key, slot)| match slot {
                    Slot::Open(table) if table.refused() || table.is_set_back() => None,
                    Slot::Open(table) => Some((now.saturating_sub(table.used.load(Relaxed)), key.clone())),
                    Slot::Opening(_) | Slot::Closing(_) => None,
                })
                .collect();
            without.sort_by(|a, b| b.0.cmp(&a.0));
            let full = open.len() >= self.max;
            let mut due = Vec::new();
            for (n, (ms, key)) in without.into_iter().enumerate() {
                let long = self.idle.is_some_and(|idle| ms >= idle.as_millis() as u64);
                let gives_way = room_wanted && full && n == 0 && ms >= self.evict.as_millis() as u64;
                if !(long || gives_way) {
                    continue;
                }
                // From here a request that names it waits for it to be closed.
                let (done, closing) = watch::channel(false);
                if let Some(Slot::Open(table)) = open.insert(key.clone(), Slot::Closing(closing)) {
                    due.push((key, table, done));
                }
            }
            due
        };
        for (key, table, done) in due {
            self.close(&key, &table);
            let mut open = self.open.blocking_lock();
            open.remove(&key);
            self.metrics.tables_open.store(open.len() as u64, Relaxed);
            self.metrics.tables_closed.fetch_add(1, Relaxed);
            drop(open);
            let _ = done.send(true);
        }
    }

    /// Close one table: what the ingest threads hold of it goes to the
    /// workers, its last rows are committed, and its threads end. A request
    /// that had found one of its lanes and not reached it finds the lane
    /// closed, and asks for the table again.
    fn close(&self, key: &str, table: &OpenTable) {
        table.closing.store(true, Relaxed);
        let lanes: Vec<Arc<Lane>> = table.lanes.iter().filter_map(|slot| slot.lock().expect("a table's lanes").take()).collect();
        for lane in &lanes {
            let mut st = lane.state.blocking_lock();
            lane.closed.store(true, Relaxed);
            lane.seal_from_a_thread(&mut st);
        }
        // A request whose rows a lane took before it was closed holds the
        // lane until its log has them. The workers end when the last lane
        // is gone, so each is waited for.
        for lane in lanes {
            let began = Instant::now();
            let mut said = false;
            while Arc::strong_count(&lane) > 1 {
                std::thread::sleep(Duration::from_millis(2));
                if !said && began.elapsed() > Duration::from_secs(30) {
                    eprintln!("the table {key} is not closed yet: a request still holds one of its lanes");
                    said = true;
                }
            }
        }
        let engine = table.engine.lock().expect("a table's engine").take();
        match engine.map(Engine::shutdown) {
            Some(Err(err)) => eprintln!("the table {key} did not close cleanly, and what its log holds is read when it is next opened: {err:#}"),
            _ => eprintln!("closed the table {key}, which no request has named for a while"),
        }
    }

    /// Every table's workers flushed, uploads finished and last commit
    /// made. The ingest threads have ended, and with them their hold on the
    /// lanes.
    fn shutdown(&self) -> Result<()> {
        // The thread that closes tables finishes the one it is on, and ends.
        self.tell(|told| told.leaving = true);
        if let Some(closer) = self.closer.lock().expect("the closer of tables").take() {
            let _ = closer.join();
        }
        let open = std::mem::take(&mut *self.open.blocking_lock());
        self.metrics.tables_open.store(0, Relaxed);
        // None is being opened or closed: the threads that do it have ended.
        let open: Vec<(String, Arc<OpenTable>)> = open
            .into_iter()
            .filter_map(|(name, slot)| match slot {
                Slot::Open(table) => Some((name, table)),
                Slot::Opening(_) | Slot::Closing(_) => None,
            })
            .collect();
        // A few at once: each waits for its uploads and its last commit,
        // and a server of hundreds of tables is given only so long to leave.
        let (next, first) = (AtomicUsize::new(0), std::sync::Mutex::new(Ok(())));
        std::thread::scope(|scope| {
            for _ in 0..open.len().min(AT_ONCE) {
                scope.spawn(|| {
                    while let Some((name, table)) = open.get(next.fetch_add(1, Relaxed)) {
                        for slot in &table.lanes {
                            slot.lock().expect("a table's lanes").take();
                        }
                        let engine = table.engine.lock().expect("a table's engine").take();
                        if let Some(Err(err)) = engine.map(Engine::shutdown) {
                            eprintln!("the table {name} did not end cleanly: {err:#}");
                            let mut first = first.lock().expect("the first table that did not end cleanly");
                            if first.is_ok() {
                                *first = Err(err);
                            }
                        }
                    }
                });
            }
        });
        first.into_inner().expect("the first table that did not end cleanly")
    }
}

/// How many tables a server starts on at once where it opens those an
/// earlier run left rows of, and how many it ends at once when it leaves.
const AT_ONCE: usize = 16;

/// How often a start says how far it is while it reads tables' logs back.
const SAY_OPENING_EVERY: Duration = Duration::from_secs(10);

/// While a start opens the `all` tables that have rows left in the log,
/// which reads their logs back before the server listens: a line every
/// `every`, how many of them are open (`opened`, until it says the start has
/// ended) and how long the start has been at it.
fn say_while_opening(all: usize, every: Duration, opened: impl Fn() -> Option<usize>, mut say: impl FnMut(String)) {
    let since = Instant::now();
    let mut next = every;
    while let Some(done) = opened().filter(|done| *done < all) {
        if since.elapsed() >= next {
            say(format!("the start has opened {done} of the {all} tables with rows left in the log after {:.1} s, and listens once it has read back the others' logs", since.elapsed().as_secs_f64()));
            next += every;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// A table to make under the root that servers of several tables are given,
/// before any request names it.
#[derive(Args, Debug)]
pub struct MakeTableArgs {
    /// The table, as requests name it in the header `siglake-table`:
    /// [namespace.]name.
    pub name: String,
    /// The root the servers are given (their --tables-root).
    #[arg(long)]
    pub tables_root: SinkSpec,
    /// What the table is made as: the settings its servers run with.
    /// --sink and --catalog-table are the table's own, whatever is given.
    #[command(flatten)]
    pub engine: EngineArgs,
}

/// Make the table, in the catalog when SIGLAKE_CATALOG names one, and say
/// where it is. One that is there already is left as it is.
pub fn run_make_table(args: MakeTableArgs) -> Result<()> {
    let name = table_named(args.name.as_bytes()).map_err(|Refusal(_, why)| anyhow::anyhow!("{:?}: {why}", args.name))?;
    println!("{}", make_table(&name, &args.tables_root, args.engine)?);
    Ok(())
}

#[derive(Args, Debug)]
pub struct MakeWorkspaceArgs {
    /// The workspace: a namespace, of lower-case letters, digits and `_`.
    pub name: String,
    /// The location the tables are under, as a server's --tables-root.
    #[arg(long)]
    pub tables_root: SinkSpec,
    /// What the tables are made as. --shape and --index are for the table
    /// of that shape's kind of telemetry; the other two are made in their
    /// kind's shape with the indexes it has by default.
    #[command(flatten)]
    pub engine: EngineArgs,
}

/// Make a workspace's three tables, `logs`, `traces` and `metrics`, and say
/// where each is. One that is there already is left as it is.
pub fn run_make_workspace(args: MakeWorkspaceArgs) -> Result<()> {
    let namespace = workspace_named(args.name.as_bytes()).map_err(|Refusal(_, why)| anyhow::anyhow!("{:?}: {why}", args.name))?;
    anyhow::ensure!(!args.engine.make_over_old_files, "--make-over-old-files is for one table: give it to siglake create-table, for each of the workspace's that is to be made anew");
    for signal in Signal::ALL {
        let mut engine = args.engine.clone();
        if engine.shape.signal() != signal {
            engine.shape = signal.shape();
            engine.index = None;
        }
        let name = TableName { namespace: namespace.clone(), table: signal.table().to_string() };
        println!("{}", make_table(&name, &args.tables_root, engine)?);
    }
    Ok(())
}

/// Make the table `name` under `root` as `engine` says, and say what was done.
fn make_table(name: &TableName, root: &SinkSpec, mut engine: EngineArgs) -> Result<serde_json::Value> {
    engine.sink = root.child(&format!("{}/{}", name.namespace, name.table));
    engine.catalog_table = Some(name.to_string());
    anyhow::ensure!(!engine.no_catalog, "a table has metadata: not with --no-catalog");
    // Only a server has the requests to forget whose rows leave the table then.
    anyhow::ensure!(!engine.go_on_from_older_version, "--go-on-from-older-version is for the start of the server that writes the table, and not for a command that makes one");
    let Some(store) = engine.table_store()? else { anyhow::bail!("--tables-root is where the tables are, not null") };
    // Ended as a program that commits and ends is: the names a commit writes again are written first.
    let (was, version, retention) = crate::sink::one_shot(async {
        let was = crate::iceberg::Table::exists(&store).await?;
        let mut table = crate::iceberg::Table::open_or_create(store.clone(), engine.table_options()).await?;
        // How long its rows are kept is the table's own from the start.
        if !was && engine.retention_secs >= 1.0 {
            table.set_retention(Retention::For(Duration::from_secs_f64(engine.retention_secs.floor()))).await?;
        }
        anyhow::Ok((was, table.version(), table.retention()))
    })??;
    Ok(serde_json::json!({"table": name.to_string(), "kind": engine.shape.signal().to_string(), "location": store.url, "version": version, "made": !was, "retention_seconds": retention.seconds()}))
}

#[derive(Args, Debug)]
pub struct RetentionArgs {
    /// The table, as requests name it in the header `siglake-table`:
    /// [namespace.]name.
    pub name: String,
    /// The root the servers are given (their --tables-root).
    #[arg(long)]
    pub tables_root: SinkSpec,
    /// Keep the table's rows for ever, whatever the programs that keep it
    /// are told.
    #[arg(long, conflicts_with = "as_told")]
    pub forever: bool,
    /// Take the table's own word away: its rows are kept as long as the
    /// program that keeps the table is told.
    #[arg(long)]
    pub as_told: bool,
    /// Where the table is. --retention-secs above zero is what the table is
    /// to keep its rows for; --sink and --catalog-table are the table's
    /// own, whatever is given.
    #[command(flatten)]
    pub engine: EngineArgs,
}

/// Say how long a table keeps its rows, after writing it down when one of
/// --retention-secs, --forever and --as-told says what it is to be. The
/// table's keeper follows it from its next look.
pub fn run_retention(args: RetentionArgs) -> Result<()> {
    let name = table_named(args.name.as_bytes()).map_err(|Refusal(_, why)| anyhow::anyhow!("{:?}: {why}", args.name))?;
    let mut engine = args.engine;
    engine.sink = args.tables_root.child(&format!("{}/{}", name.namespace, name.table));
    engine.catalog_table = Some(name.to_string());
    anyhow::ensure!(!engine.no_catalog, "a table has metadata: not with --no-catalog");
    let Some(store) = engine.table_store()? else { anyhow::bail!("--tables-root is where the tables are, not null") };
    let engine = engine;
    let to = match (engine.retention_secs >= 1.0, args.forever, args.as_told) {
        (true, false, false) => Some(Retention::For(Duration::from_secs_f64(engine.retention_secs.floor()))),
        (false, true, false) => Some(Retention::Forever),
        (false, false, true) => Some(Retention::Unsaid),
        (false, false, false) => None,
        _ => anyhow::bail!("one of --retention-secs, --forever and --as-told"),
    };
    let (changed, version, retention) = crate::sink::one_shot(async {
        let made = crate::iceberg::Table::made_as(&store).await?.with_context(|| format!("there is no table {name} at {}", store.url))?;
        // As one that merges the table's files opens it: its kind, and no word on its indexes.
        let options = crate::iceberg::TableOptions { shape: made.shape, partition: made.partition, ..Default::default() };
        let mut table = crate::iceberg::Table::open(store.clone(), options).await?.with_context(|| format!("there is no table {name} at {}", store.url))?;
        let changed = match to {
            Some(to) => table.set_retention(to).await?,
            None => false,
        };
        anyhow::Ok((changed, table.version(), table.retention()))
    })??;
    println!("{}", serde_json::json!({"table": name.to_string(), "location": store.url, "version": version, "retention_seconds": retention.seconds(), "changed": changed}));
    Ok(())
}

/// Read again, every `every`, how much is kept of damaged files under the
/// log's directory `root` ([`crate::wal::damaged_kept_bytes`]), until
/// `stop`: what a start counted there shows nothing once somebody has
/// cleared it away, with no start between.
fn watch_damaged(metrics: Arc<Metrics>, root: PathBuf, stop: Arc<AtomicBool>, every: Duration) -> Result<()> {
    std::thread::Builder::new().name("damaged".into()).spawn(move || {
        let mut looked = Instant::now();
        while !stop.load(Relaxed) {
            std::thread::sleep(every.min(Duration::from_secs(1)));
            if looked.elapsed() >= every {
                metrics.wal_damaged_kept_bytes.store(crate::wal::damaged_kept_bytes(&root), Relaxed);
                looked = Instant::now();
            }
        }
    })?;
    Ok(())
}

/// Every file under `dir` that can be listed, for the tests.
#[cfg(test)]
fn walkdir(dir: &std::path::Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    let mut dirs = vec![dir.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else { continue };
        for entry in entries.flatten() {
            let path = entry.path();
            match path.is_dir() {
                true => dirs.push(path),
                false => files.push(path),
            }
        }
    }
    files
}

/// Replay into `engine` what an earlier run acknowledged of its table and
/// did not commit: the segments left in the log at `dir`, but for those the
/// last commit before this start says it covers.
fn replay(engine: &Engine, dir: &std::path::Path, shape: crate::batch::Shape, metrics: &Metrics, seen: Option<&crate::seen::Seen>, at_damage: &crate::wal::AtDamage) -> Result<()> {
    let committed = engine.logged().map(crate::wal::recorded).unwrap_or_default();
    let (left, let_go) = crate::wal::left(dir, shape, &committed, &at_damage.most)?;
    if let_go > 0 {
        eprintln!("{let_go} wal segments were committed before the server stopped: not replayed");
    }
    // What the server took for this table before it stopped is remembered:
    // the requests whose rows it had committed, by the keys kept beside the
    // log, and below those the log still holds, by the keys in it.
    if let Some(seen) = seen {
        seen.load(dir);
    }
    if left.is_empty() {
        return Ok(());
    }
    // One at a time, each when the workers have room for it.
    let (sender, started) = (engine.sender(), std::time::Instant::now());
    let (mut segments, mut rows, mut bytes) = (0u64, 0u64, 0u64);
    // What of the log was not replayed, to be said: torn ends, the files
    // that held nothing whole and were deleted, and, file by file, damage.
    let (mut torn, mut emptied) = ((0u64, 0u64), 0u64);
    // And the two ends a loss of power leaves, each in words of its own.
    let (mut unwritten, mut lengthened) = ((0u64, 0u64), (0u64, 0u64));
    for path in &left {
        let read = crate::wal::read_back(path, shape, at_damage)?;
        if read.torn > 0 {
            torn = (torn.0 + 1, torn.1 + read.torn);
        }
        if read.unwritten > 0 {
            unwritten = (unwritten.0 + 1, unwritten.1 + read.unwritten);
        }
        if read.lengthened > 0 {
            lengthened = (lengthened.0 + 1, lengthened.1 + read.lengthened);
        }
        if let Some(damage) = &read.damage {
            // Said where it is found, and counted for as long as the
            // server runs; what is kept of it is counted until somebody
            // clears it, by the starts after this one too.
            eprintln!("{}", damage.said(&at_damage.root));
            metrics.wal_damaged_files.fetch_add(1, Relaxed);
            metrics.wal_damaged_bytes.fetch_add(damage.bytes, Relaxed);
            metrics.wal_damaged_kept_bytes.store(crate::wal::damaged_kept_bytes(&at_damage.root), Relaxed);
        }
        // A damaged file with nothing whole in it is kept, and said with
        // its damage: not one of these.
        emptied += (read.deleted && read.damage.is_none()) as u64;
        let Some(segment) = read.segment else { continue };
        if let Some(seen) = seen {
            seen.read_back(&segment.keys);
        }
        segments += 1;
        rows += segment.records;
        bytes += segment.bytes as u64;
        metrics.records_in.fetch_add(segment.records, Relaxed);
        metrics.bytes_in.fetch_add(segment.bytes as u64, Relaxed);
        sender.send(segment);
    }
    eprintln!("replayed {segments} wal segments ({rows} rows, {} MiB) in {:.2} s", bytes >> 20, started.elapsed().as_secs_f64());
    // A server told --wal-sync none answers before it writes: said with each.
    const UNSYNCED: &str = "Where the log is synced (--wal-sync data, the default) nothing in them was acknowledged; a server told --wal-sync none answers a request before it is written to the log, and what a kill or a loss of power kept from the log may have been acknowledged";
    if torn.0 > 0 {
        eprintln!(
            "{} wal segments ended torn, as a server stopped in the middle of a write leaves them: the {} bytes after their last whole request were not replayed. {UNSYNCED}",
            torn.0, torn.1
        );
    }
    if unwritten.0 > 0 {
        eprintln!(
            "{} wal segments ended in bytes their file system never wrote, as a loss of power in the middle of a write leaves them: the {} bytes at their ends lie in blocks it had set aside and not written, are no part of what the server wrote, and were not replayed. {UNSYNCED}",
            unwritten.0, unwritten.1
        );
    }
    if lengthened.0 > 0 {
        eprintln!(
            "{} wal segments ended in a length without its bytes, as a loss of power leaves them where the file system had taken a file's new length and not yet written the bytes: the {} bytes after their last whole request are nothing to the file's end, inside one block of the file system, and were not replayed. {UNSYNCED}",
            lengthened.0, lengthened.1
        );
    }
    if emptied > 0 {
        eprintln!("{emptied} files of the log held no whole request and were deleted: they held nothing at all, or a torn end, and no damage");
    }
    Ok(())
}

/// Everything one ingest thread owns.
struct Shard {
    /// Which of the ingest threads this is.
    id: usize,
    /// The lane of the server's own table.
    own: Arc<Lane>,
    /// Whether the server's own table is nowhere (`--sink null`) while
    /// requests may name others: then a request that names none is for the
    /// default workspace.
    own_nowhere: bool,
    /// The tables requests may name, if they may, and this thread's lanes
    /// for those it has had requests for.
    tables: Option<Arc<Tables>>,
    /// By what the header said, so that a request for a table this thread
    /// knows costs one lookup. The table holds the lane: when the table is
    /// closed, the lane is gone from here too.
    named: std::sync::Mutex<HashMap<Vec<u8>, Weak<Lane>>>,
    /// The server's memory for segments, a permit a MiB, and how many
    /// there are.
    permits: Arc<Semaphore>,
    budget: u32,
    segment_bytes: usize,
    max_segment_age: Duration,
    limits: Limits,
    metrics: Arc<Metrics>,
    /// The tokens a request has to bear one of, if the server was given any.
    tokens: Option<Arc<Tokens>>,
    /// What each workspace may send a second, if the server was told.
    limited: Option<Arc<crate::limits::Limits>>,
    /// The requests the server remembers, so that one sent again is not
    /// taken twice, if it remembers any.
    seen: Option<Arc<crate::seen::Seen>>,
    /// The workspace the server's own table is in, for a token to be for.
    own_workspace: String,
    /// The age at which a connection's sender is asked to open another.
    max_connection_age: Option<Duration>,
    /// How long a request may wait for room before it is refused.
    max_wait: Option<Duration>,
    /// Whether what the server takes is written to a log before it is
    /// answered.
    logged: bool,
}

/// The server had no room for a request in as long as one may wait.
#[derive(Debug)]
struct NoRoom;

impl std::fmt::Display for NoRoom {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("no room for the request in as long as one may wait")
    }
}

impl std::error::Error for NoRoom {}

/// What `waited` gives, unless that takes past `until`.
async fn within<T>(until: Option<tokio::time::Instant>, waited: impl std::future::Future<Output = T>) -> Result<T, NoRoom> {
    match until {
        Some(until) => tokio::time::timeout_at(until, waited).await.map_err(|_| NoRoom),
        None => Ok(waited.await),
    }
}

/// How long the requests under way are given to be answered once the server
/// has been told to stop.
const LEAVE: Duration = Duration::from_secs(10);

/// What a server that was told to stop waits for now, by its own figures:
/// `answering` while its request threads have not ended. `refused` is how
/// many tries of an upload had failed when it was told.
fn waits_for(m: &Metrics, answering: bool, refused: u64) -> String {
    let count = |n: u64, one: &str, more: &str| (n > 0).then(|| format!("{n} {}", if n == 1 { one } else { more }));
    let (uploads, refused) = (m.uploads_in_flight.load(Relaxed), m.upload_retries.load(Relaxed).saturating_sub(refused));
    let waits: Vec<String> = [
        answering.then(|| "the requests under way to be answered".to_string()),
        count(m.queue_depth.load(Relaxed), "segment of requests to be written", "segments of requests to be written"),
        count(uploads, "file on its way to the store", "files on their way to the store").map(|files| match refused {
            0 => files,
            refused => format!("{files} (which failed {refused} tries since: a file the store refuses is tried until it is taken, and the log, where there is one, has its rows)"),
        }),
        count(m.uncommitted_batches.load(Relaxed), "batch of rows to be committed", "batches of rows to be committed"),
        count(m.merges_in_flight.load(Relaxed), "merge under way or waiting for its place", "merges under way or waiting for their place"),
        count(m.old_merges_in_flight.load(Relaxed), "merge of old files to be ended where it is", "merges of old files to be ended where they are"),
    ]
    .into_iter()
    .flatten()
    .collect();
    match waits.is_empty() {
        true => "the last writes to the tables".to_string(),
        false => waits.join(", "),
    }
}

/// Says in the log what a server that was told to stop still waits for, two
/// seconds in and every ten after that, until this is let go of. A stop
/// takes as long as what is under way does, which may be a merge of many
/// rows or a store that takes no file, and said nothing meanwhile.
struct StopSays {
    /// Whether the request threads have ended, and whether the stop has.
    told: Arc<(std::sync::Mutex<(bool, bool)>, std::sync::Condvar)>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl StopSays {
    fn begin(metrics: Arc<Metrics>, first: Duration, then: Duration, mut say: impl FnMut(String) + Send + 'static) -> StopSays {
        let told = Arc::new((std::sync::Mutex::new((false, false)), std::sync::Condvar::new()));
        let (theirs, refused, began) = (told.clone(), metrics.upload_retries.load(Relaxed), Instant::now());
        let thread = std::thread::Builder::new().name("stop-says".into()).spawn(move || {
            let mut next = first;
            let mut told = theirs.0.lock().expect("how far the stop is");
            while !told.1 {
                let waits = next.saturating_sub(began.elapsed());
                if waits.is_zero() {
                    say(format!("stopping for {:.0} s: waits for {}", began.elapsed().as_secs_f64(), waits_for(&metrics, !told.0, refused)));
                    next += then;
                    continue;
                }
                told = theirs.1.wait_timeout(told, waits).expect("how far the stop is").0;
            }
        });
        StopSays { told, thread: thread.ok() }
    }

    /// The request threads have ended.
    fn answered(&self) {
        self.told.0.lock().expect("how far the stop is").0 = true;
    }
}

impl Drop for StopSays {
    fn drop(&mut self) {
        self.told.0.lock().expect("how far the stop is").1 = true;
        self.told.1.notify_all();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// `age`, up to a tenth either side.
fn about(age: Duration) -> Duration {
    use std::hash::{BuildHasher, Hasher};
    let roll = std::collections::hash_map::RandomState::new().build_hasher().finish();
    age.mul_f64(0.9 + 0.2 * ((roll >> 11) as f64 / (1u64 << 53) as f64))
}

/// Serve one connection until it ends. At `age`, or when `leaving` says
/// the server has been told to stop, its sender is asked to end it: what is
/// under way on it is answered, with it HTTP/2 is told GOAWAY and HTTP/1
/// `Connection: close`, and no further request is read from it. Says
/// whether it was its age that ended it.
async fn serve_one<F, Fut>(server: &auto::Builder<TokioExecutor>, stream: tokio::net::TcpStream, answer: F, age: Option<Duration>, mut leaving: watch::Receiver<bool>) -> bool
where
    F: Fn(Request<Incoming>) -> Fut,
    Fut: std::future::Future<Output = Result<Response<RespBody>, Infallible>> + Send + 'static,
{
    let conn = server.serve_connection(TokioIo::new(stream), service_fn(answer));
    tokio::pin!(conn);
    let aged = tokio::time::sleep(age.unwrap_or(Duration::from_secs(1)));
    tokio::pin!(aged);
    let (mut asked, mut by_age) = (false, false);
    loop {
        tokio::select! {
            _ = conn.as_mut() => return by_age,
            _ = aged.as_mut(), if !asked && age.is_some() => {
                (asked, by_age) = (true, true);
                conn.as_mut().graceful_shutdown();
            }
            _ = leaving.changed(), if !asked => {
                asked = true;
                conn.as_mut().graceful_shutdown();
            }
        }
    }
}

/// How large a request may be, in bytes.
#[derive(Debug, Clone, Copy)]
struct Limits {
    /// An HTTP body as it arrives.
    body: usize,
    /// An HTTP body after decompression.
    decompressed: usize,
    /// A gRPC message, as it arrives and after decompression.
    grpc_message: usize,
    /// The rows of one request, which are not bytes: see
    /// [`ServeArgs::max_request_rows`].
    rows: u64,
    /// One of them, as its columns hold it.
    row: usize,
}

impl Shard {
    /// The lane for a request: that of the table it names, or of its
    /// workspace's table of the request's kind. One that names neither goes
    /// to the server's own table when that holds the kind, and otherwise to
    /// the default workspace's.
    /// The workspace a request of the kind `signal` is for when it names
    /// none, as [`Shard::lane`] has it: the server's own table's, or the
    /// default one.
    fn home(&self, signal: Signal) -> &str {
        match !self.own_nowhere && self.own.shape.signal() == signal {
            true => self.own_workspace.as_str(),
            false => DEFAULT_WORKSPACE,
        }
    }

    /// What a request's table is known by to this thread: whether it names a
    /// table (`t`) or a workspace (`w`), and which. None for the server's own
    /// table.
    fn names<'a>(&self, to: Addressed<'a>) -> Option<(u8, &'a [u8])> {
        match (to.table, to.workspace) {
            (Some(table), _) => Some((b't', table.as_bytes())),
            (None, Some(workspace)) => Some((b'w', workspace.as_bytes())),
            (None, None) if !self.own_nowhere && self.own.shape.signal() == to.signal => None,
            (None, None) => Some((b'w', DEFAULT_WORKSPACE.as_bytes())),
        }
    }

    /// The lane a request of this thread had before for the same table, if
    /// one did and the table is open.
    fn known(&self, to: Addressed<'_>) -> Option<Arc<Lane>> {
        let Some((which, value)) = self.names(to) else { return Some(self.own.clone()) };
        // By the kind as well: a workspace is three tables.
        let key = [&[to.signal as u8, which][..], value].concat();
        let known = self.named.lock().expect("a thread's lanes").get(&key).and_then(Weak::upgrade);
        known.filter(|lane| !lane.closed.load(Relaxed))
    }

    async fn lane(&self, to: Addressed<'_>) -> Result<Arc<Lane>, Refusal> {
        let Some((which, value)) = self.names(to) else { return Ok(self.own.clone()) };
        let Some(tables) = &self.tables else { return Err(Refusal(StatusCode::NOT_FOUND, "this server writes one table, and takes no request that names one".into())) };
        if let Some(lane) = self.known(to) {
            lane.used.store(unix_ms(), Relaxed);
            return Ok(lane);
        }
        let key = [&[to.signal as u8, which][..], value].concat();
        let name = match which {
            b't' => table_named(value)?,
            _ => TableName { namespace: workspace_named(value)?, table: to.signal.table().to_string() },
        };
        let lane = tables.lane(&name, to.signal, self.id).await?;
        if lane.shape.signal() != to.signal {
            return Err(Refusal(StatusCode::BAD_REQUEST, "the table named holds another kind of telemetry than this endpoint takes".into()));
        }
        self.named.lock().expect("a thread's lanes").insert(key, Arc::downgrade(&lane));
        Ok(lane)
    }

    /// Permits for `bytes` more of a segment: all there are at most, so
    /// that the largest request is not asked for more than can be had.
    fn permits_for(&self, bytes: usize) -> u32 {
        (bytes.div_ceil(PERMIT_BYTES).max(1) as u32).min(self.budget)
    }

    /// Every lane this thread has: its own table's and those of the tables
    /// it has had requests for.
    fn lanes(&self) -> Vec<Arc<Lane>> {
        let mut lanes = vec![self.own.clone()];
        let mut named = self.named.lock().expect("a thread's lanes");
        // Those of tables closed since are gone.
        named.retain(|_, lane| lane.strong_count() > 0);
        lanes.extend(named.values().filter_map(Weak::upgrade));
        lanes
    }

    /// Add an accepted payload to the open segment. Resolves when the payload
    /// is as durable as the configuration promises.
    ///
    /// A lane's lock is only ever contended by tasks of this shard's own
    /// thread. A segment takes of the server's memory for segments as it
    /// grows. When there is none to be had at once, the segment that is
    /// open goes to the workers as it is, which gives back what it holds
    /// once they have decoded it, and the request waits for memory with no
    /// lock held: the clock that closes this thread's segments at their
    /// age, those of other tables among them, is then never behind a
    /// request that waits. A request that waits is not answered, and that
    /// is how memory pressure reaches the senders. It waits no longer than
    /// a request may ([`NoRoom`]): past that nothing of it has been taken,
    /// and its sender is told to send again, which a sender that has
    /// waited out its own patience cannot know.
    ///
    /// `wire` is the body as it arrived and `encoding` says how it is
    /// compressed; that is what goes to the log. `payload` is the same body
    /// decompressed, which is what the workers decode.
    ///
    /// `key` is what the request is remembered by, where the server
    /// remembers requests: one taken before under the same key is not
    /// added, and what is said is what the first was remembered with, for
    /// the answer to wait for ([`crate::seen::Seen::durable`]).
    ///
    /// Says [`Appended::Closed`], with nothing added, when the lane's table
    /// has been closed since the request found the lane.
    #[allow(clippy::too_many_arguments)]
    async fn append(&self, lane: &Lane, payload: Bytes, records: u64, wire: Bytes, encoding: Encoding, arrived: u64, untold: Option<Arc<crate::repairs::Untold>>, key: Option<crate::seen::Key>) -> Result<Appended> {
        let began = Instant::now();
        let until = self.max_wait.map(|most| tokio::time::Instant::now() + most);
        // Its place among the requests remembered, from before it waits for
        // room: the same request arriving meanwhile is not taken beside it.
        // Let go of wherever this one is not taken after all.
        let claim = match (&self.seen, key) {
            (Some(seen), Some(key)) => match seen.claim(key) {
                Ok(claim) => Some(claim),
                Err(with) => return Ok(Appended::Before(with)),
            },
            _ => None,
        };
        let wal_seq = {
            let mut st = within(until, lane.state.lock()).await?;
            loop {
                if lane.closed.load(Relaxed) {
                    return Ok(Appended::Closed);
                }
                let Some(seg) = st.open.as_mut() else {
                    let first = self.permits_for(payload.len());
                    let permit = match self.permits.clone().try_acquire_many_owned(first) {
                        Ok(permit) => permit,
                        Err(_) => {
                            drop(st);
                            let permit = within(until, self.permits.clone().acquire_many_owned(first)).await?.context("server is shutting down")?;
                            st = within(until, lane.state.lock()).await?;
                            if st.open.is_some() {
                                // Another request opened one meanwhile.
                                continue;
                            }
                            permit
                        }
                    };
                    let id = st.next_id;
                    st.next_id += 1;
                    st.open = Some(OpenSegment {
                        id,
                        payloads: Vec::with_capacity(64),
                        from: Vec::with_capacity(64),
                        keys: Vec::new(),
                        bytes: 0,
                        records: 0,
                        created: Instant::now(),
                        wal_path: lane.wal.as_ref().map(|w| w.open_segment(id)),
                        last_frame: None,
                        logged: 0,
                        permit,
                        room: first as usize * PERMIT_BYTES,
                    });
                    break;
                };
                let wanted = seg.bytes + payload.len();
                if wanted <= seg.room {
                    break;
                }
                let more = self.permits_for(wanted - seg.room);
                match self.permits.clone().try_acquire_many_owned(more) {
                    Ok(permit) => {
                        seg.permit.merge(permit);
                        seg.room += more as usize * PERMIT_BYTES;
                        break;
                    }
                    // Past its time the segment is on its way all the same.
                    Err(_) => within(until, lane.seal(&mut st)).await?,
                }
            }
            // From here the request is taken.
            let waited = began.elapsed().as_nanos() as u64;
            self.metrics.request_wait_ns.fetch_add(waited, Relaxed);
            self.metrics.request_wait_max_ns.fetch_max(waited, Relaxed);
            // And counted here, not where it is answered: a sender that
            // closes its connection before the answer has its rows in the
            // table all the same.
            counted(&self.metrics, lane, records, payload.len() as u64, arrived);
            let seg = st.open.as_mut().expect("segment was just opened");
            let wal_seq = lane.wal.as_ref().map(|w| {
                seg.logged += (crate::wal::FRAME_HEADER + wire.len() + key.map_or(0, |key| key.len())) as u64;
                w.append(seg.id, wire, encoding, key)
            });
            seg.last_frame = wal_seq.or(seg.last_frame);
            // Remembered as taken from here, with what the answer to the
            // same request sent again waits for: the sync this one waits for.
            if let Some(claim) = claim {
                claim.taken(crate::seen::pending(self.id, wal_seq));
            }
            seg.keys.extend(key);
            seg.bytes += payload.len();
            seg.records += records;
            seg.payloads.push(payload);
            seg.from.push(untold);
            // At its bytes, or at as many rows as one request may hold: rows
            // that say little are many to the byte, and a worker decodes a
            // whole segment into the batch it writes a file from.
            if seg.bytes >= self.segment_bytes || seg.records >= self.limits.rows {
                // The request is taken: past its time it goes on to be
                // answered, and the segment is on its way without it.
                let _ = within(until, lane.seal(&mut st)).await;
            }
            wal_seq
        };
        if let (Some(wal), Some(seq)) = (&lane.wal, wal_seq) {
            wal.wait_durable(seq).await?;
        }
        Ok(Appended::Taken)
    }

    /// Close this thread's segments that are at their age. One whose table
    /// has a full queue of them waits for its place on a task of its own:
    /// the other tables' are closed at their age whatever the workers of
    /// that one wait for.
    async fn seal_if_old(&self) {
        for lane in self.lanes() {
            // Held, it is by a request that waits for the same queue or by
            // that task: the segment that was open is on its way.
            let Ok(st) = lane.state.try_lock() else { continue };
            if st.open.as_ref().is_none_or(|s| s.created.elapsed() < self.max_segment_age) {
                continue;
            }
            drop(st);
            let mut sealed = Box::pin(async move { lane.seal(&mut *lane.state.lock().await).await });
            if futures_util::poll!(&mut sealed).is_pending() {
                tokio::spawn(sealed);
            }
        }
    }

    async fn seal_now(&self) {
        futures_util::future::join_all(self.lanes().into_iter().map(|lane| async move { lane.seal(&mut *lane.state.lock().await).await })).await;
    }
}

impl Lane {
    /// The same as [`Lane::seal`] from a thread that is no task's.
    fn seal_from_a_thread(&self, st: &mut ShardState) {
        let Some(seg) = st.open.take() else { return };
        if let Some(wal) = &self.wal {
            wal.close_segment(seg.id);
        }
        // What the commit of its rows waits for: the last of its frames.
        let synced = self.wal.as_ref().zip(seg.last_frame).map(|(wal, seq)| wal.synced(seq));
        self.sender.send(Segment { payloads: seg.payloads, from: seg.from, keys: seg.keys, bytes: seg.bytes, records: seg.records, created: seg.created, wal_path: seg.wal_path, logged: seg.logged, permit: Some(seg.permit), synced });
    }

    async fn seal(&self, st: &mut ShardState) {
        let Some(seg) = st.open.take() else { return };
        if let Some(wal) = &self.wal {
            wal.close_segment(seg.id);
        }
        // What the commit of its rows waits for: the last of its frames.
        let synced = self.wal.as_ref().zip(seg.last_frame).map(|(wal, seq)| wal.synced(seq));
        self.sender
            .send_async(Segment {
                payloads: seg.payloads,
                from: seg.from,
                keys: seg.keys,
                bytes: seg.bytes,
                records: seg.records,
                created: seg.created,
                wal_path: seg.wal_path,
                logged: seg.logged,
                permit: Some(seg.permit),
                synced,
            })
            .await;
    }
}

pub(crate) type RespBody = BoxBody<Bytes, Infallible>;

fn respond(status: StatusCode, content_type: &'static str, body: impl Into<Bytes>) -> Response<RespBody> {
    let mut resp = Response::new(Full::new(body.into()).boxed());
    *resp.status_mut() = status;
    resp.headers_mut().insert(CONTENT_TYPE, HeaderValue::from_static(content_type));
    resp
}

fn text(status: StatusCode, msg: impl Into<Bytes>) -> Response<RespBody> {
    let mut resp = respond(status, "text/plain", msg);
    if status == StatusCode::UNAUTHORIZED {
        resp.headers_mut().insert(WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
    }
    resp
}

/// A refused request: the status to send and why.
struct Refusal(StatusCode, Cow<'static, str>);

/// Whether a refusal is only for now, so that its sender is told when to
/// send again. There are two: 503 from a server that cannot take the
/// request (it has as many tables open as it may, cannot open the table,
/// or is stopping), and 429 from one that is well and has had no room for
/// it, which is a server asking its senders to slow down. OTLP has a
/// sender try again on either.
fn for_now(status: StatusCode) -> bool {
    matches!(status, StatusCode::SERVICE_UNAVAILABLE | StatusCode::TOO_MANY_REQUESTS)
}

/// What a request that is not taken is answered over HTTP.
pub(crate) fn refused(status: StatusCode, why: impl Into<Bytes>) -> Response<RespBody> {
    let mut resp = text(status, why);
    if for_now(status) {
        resp.headers_mut().insert("retry-after", HeaderValue::from_static("1"));
    }
    resp
}

/// The `Status` message OTLP has a server answer a refused request, as
/// JSON: the code its refusal has over gRPC, and why.
fn status_json(status: StatusCode, why: &str) -> String {
    serde_json::json!({"code": grpc_status(status), "message": why}).to_string()
}

/// What a request sent as JSON is answered when it is not taken: as a
/// request sent as protobuf is, with the reason as JSON.
fn refused_json(status: StatusCode, why: &str) -> Response<RespBody> {
    let mut resp = respond(status, "application/json", status_json(status, why));
    if status == StatusCode::UNAUTHORIZED {
        resp.headers_mut().insert(WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
    }
    if for_now(status) {
        resp.headers_mut().insert("retry-after", HeaderValue::from_static("1"));
    }
    resp
}

/// Whether a request has the allocator give back what it can
/// (`/heap/collect`), of a server started to be looked into (`counting`):
/// one by POST that bears no `Origin`. This address acts, where the
/// others a server answers of itself only say. A browser makes a GET of
/// whatever address a page names (an image, a frame), and a form's POST
/// without asking ahead, and the page need read nothing of the reply for
/// the allocator to have been asked; but a browser sends the page's
/// `Origin` with every POST. What a person sends by hand bears none.
fn collects<B>(request: &Request<B>, counting: bool) -> bool {
    counting && request.method() == Method::POST && request.uri().path() == "/heap/collect" && !request.headers().contains_key(ORIGIN)
}

/// Whether a content type is JSON, whatever is said after it of its
/// characters.
fn is_json(content_type: &str) -> bool {
    content_type.split(';').next().unwrap_or("").trim().eq_ignore_ascii_case("application/json")
}

/// A refusal's status over gRPC. What is refused only for now is
/// UNAVAILABLE, whichever of the two it is over HTTP: that is the status
/// OTLP has a sender try again on, where RESOURCE_EXHAUSTED is tried again
/// only when the answer says that it may be.
pub(crate) fn grpc_status(status: StatusCode) -> u32 {
    match status {
        StatusCode::SERVICE_UNAVAILABLE | StatusCode::TOO_MANY_REQUESTS => 14, // UNAVAILABLE
        StatusCode::PAYLOAD_TOO_LARGE => 8,                                    // RESOURCE_EXHAUSTED
        StatusCode::NOT_FOUND => 5,                                            // NOT_FOUND
        StatusCode::UNSUPPORTED_MEDIA_TYPE => 12,                              // UNIMPLEMENTED
        StatusCode::UNAUTHORIZED => 16,                                        // UNAUTHENTICATED
        StatusCode::FORBIDDEN => 7,                                            // PERMISSION_DENIED
        _ => 3,                                                                // INVALID_ARGUMENT
    }
}

async fn read_body(req: Request<Incoming>, limit: usize) -> Result<Bytes, Refusal> {
    let hint = req
        .headers()
        .get(CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(0);
    if hint > limit {
        return Err(Refusal(StatusCode::PAYLOAD_TOO_LARGE, "request body too large".into()));
    }
    let mut body = req.into_body();
    // A body that arrives in one piece is used as it is; only a body split
    // over several frames is copied together.
    let mut first: Option<Bytes> = None;
    let mut buf: Vec<u8> = Vec::new();
    let mut total = 0usize;
    while let Some(frame) = body.frame().await {
        let frame = frame.map_err(|_| Refusal(StatusCode::BAD_REQUEST, "error reading request body".into()))?;
        let Ok(data) = frame.into_data() else { continue };
        total += data.len();
        if total > limit {
            return Err(Refusal(StatusCode::PAYLOAD_TOO_LARGE, "request body too large".into()));
        }
        if buf.is_empty() {
            match first.take() {
                None => {
                    first = Some(data);
                    continue;
                }
                Some(head) => {
                    buf.reserve(hint.max(head.len() + data.len()));
                    buf.extend_from_slice(&head);
                }
            }
        }
        buf.extend_from_slice(&data);
    }
    Ok(first.unwrap_or_else(|| Bytes::from(buf)))
}

/// A request's body decompressed, and the encoding the log may keep it in
/// as it arrived ([`take_sent`]). A gzip body of several members is none:
/// 1.0.1 and earlier took the first and logged the whole, and what reads a
/// log back tells such a body by its members ([`crate::wal`]).
fn decompress(encoding: Encoding, body: Bytes, limit: usize) -> Result<(Bytes, Encoding), Refusal> {
    let mut several = false;
    let payload = inflate_asking(encoding, body, limit, &mut several).map_err(|err| match err {
        InflateError::Corrupt => Refusal(StatusCode::BAD_REQUEST, "request body does not decompress".into()),
        InflateError::TooLarge => Refusal(StatusCode::PAYLOAD_TOO_LARGE, "request body too large".into()),
    })?;
    Ok((payload, if several { Encoding::Identity } else { encoding }))
}

fn encoding_of(name: Option<&str>) -> Result<Encoding, Refusal> {
    encoding_named(name).ok_or(Refusal(StatusCode::UNSUPPORTED_MEDIA_TYPE, "unsupported content-encoding".into()))
}

/// Take one export request for the table its header names, or for the
/// server's own: `wire` as it arrived, `payload` decompressed.
async fn take(shard: &Shard, to: Addressed<'_>, wire: Bytes, encoding: Encoding, payload: Bytes) -> Result<Took, Refusal> {
    let arrived = wire.len() as u64;
    take_arrived(shard, to, wire, encoding, payload, arrived).await
}

/// [`take`] for a request the log keeps in another writing than it arrived
/// in: `wire` is what the log keeps, and `arrived` how many bytes the
/// request was on the wire, which is what it is counted by.
async fn take_arrived(shard: &Shard, to: Addressed<'_>, wire: Bytes, encoding: Encoding, payload: Bytes, arrived: u64) -> Result<Took, Refusal> {
    // A table closed for want of requests between this one's finding its
    // lane and its rows reaching it is opened again, and the request taken
    // then.
    for _ in 0..16 {
        let lane = shard.lane(to).await?;
        if let Some(took) = accept(shard, &lane, wire.clone(), encoding, payload.clone(), arrived, to.untold, to.key.map(HeaderValue::as_bytes)).await? {
            return Ok(took);
        }
    }
    Err(Refusal(StatusCode::SERVICE_UNAVAILABLE, "the table could not be opened".into()))
}

thread_local! {
    /// This thread's compressor for what it writes to the log of its own
    /// making ([`for_the_log`]): made once, since a new one for every
    /// request costs more than a small request's compression does.
    static LOG_ZSTD: std::cell::RefCell<Option<zstd::bulk::Compressor<'static>>> = const { std::cell::RefCell::new(None) };
}

/// The level a request is compressed at for the log: the quickest of
/// zstd's ordinary ones, which leaves OTLP protobuf at about a tenth.
const LOG_ZSTD_LEVEL: i32 = 1;

/// A request's protobuf as the log keeps it, where no sender compressed
/// it: one that arrived as JSON, which the server rewrote, or one sent as
/// protobuf and plain ([`take_sent`]). The log holds protobuf, so that
/// what reads it back reads one writing, and a request its sender
/// compressed is kept as it arrived. What nobody compressed is compressed
/// here: written as it is, a server writes ten times the bytes to its log
/// that one taking compressed protobuf does, and the log's disk bounds
/// what it can take long before its processors do. A server without a log
/// has nothing to compress for.
fn for_the_log(shard: &Shard, payload: &Bytes) -> (Bytes, Encoding) {
    if !shard.logged {
        return (payload.clone(), Encoding::Identity);
    }
    let compressed = LOG_ZSTD.with(|own| {
        let mut own = own.borrow_mut();
        if own.is_none() {
            *own = zstd::bulk::Compressor::new(LOG_ZSTD_LEVEL).ok();
        }
        own.as_mut().and_then(|zstd| zstd.compress(payload).ok())
    });
    match compressed {
        Some(compressed) if compressed.len() < payload.len() => (Bytes::from(compressed), Encoding::Zstd),
        // What does not compress, or could not be: as it is.
        _ => (payload.clone(), Encoding::Identity),
    }
}

/// Take a request that arrived as protobuf. One its sender compressed is
/// kept in the log as it arrived. One sent plain, or in a writing the log
/// does not keep ([`decompress`]), is compressed for the log by this thread
/// ([`for_the_log`]) and counted by the bytes that arrived.
async fn take_sent(shard: &Shard, to: Addressed<'_>, wire: Bytes, encoding: Encoding, payload: Bytes) -> Result<Took, Refusal> {
    if encoding != Encoding::Identity {
        return take(shard, to, wire, encoding, payload).await;
    }
    let arrived = wire.len() as u64;
    let (wire, kept) = for_the_log(shard, &payload);
    take_arrived(shard, to, wire, kept, payload, arrived).await
}

/// Check and append one export request of the signal the table holds: it
/// is counted where it is taken ([`Shard::append`]). Says nothing, with
/// nothing taken or counted, when the lane's table has been closed since
/// the request found the lane.
///
/// `said` is what the sender calls the request, if it gave it a name. One
/// the server remembers having taken, by its bytes, its table and that
/// name, is not taken again: it is answered as taken once the first is as
/// durable as that answer promises, counted as sent twice and not among
/// the requests taken, and counted against what its workspace may send
/// like any other.
#[allow(clippy::too_many_arguments)]
async fn accept(shard: &Shard, lane: &Lane, wire: Bytes, encoding: Encoding, payload: Bytes, arrived: u64, untold: Option<&Arc<crate::repairs::Untold>>, said: Option<&[u8]>) -> Result<Option<Took>, Refusal> {
    let sent = lane.shape.count(&payload).map_err(|_| Refusal(StatusCode::BAD_REQUEST, "malformed export request".into()))?;
    let records = sent.rows;
    if records > shard.limits.rows {
        return Err(Refusal(StatusCode::PAYLOAD_TOO_LARGE, "more rows than a request may hold".into()));
    }
    if !crate::room::plain(lane.shape, &sent, shard.limits.row) {
        if let Some(large) = looked_at(shard, lane.shape, payload.clone()).await? {
            return Err(Refusal(StatusCode::PAYLOAD_TOO_LARGE, large.to_string().into()));
        }
    }
    let m = &shard.metrics;
    let len = payload.len() as u64;
    let mut took = Took::Now;
    if records > 0 {
        let key = shard.seen.as_ref().map(|_| crate::seen::key(lane.seed, &payload, said));
        let appended = shard.append(lane, payload, records, wire, encoding, arrived, untold.cloned(), key).await.map_err(|err| match err.is::<NoRoom>() {
            true => no_room(m),
            false => Refusal(StatusCode::SERVICE_UNAVAILABLE, "ingest is unavailable".into()),
        })?;
        match appended {
            Appended::Taken => {}
            Appended::Closed => return Ok(None),
            Appended::Before(with) => {
                let until = shard.max_wait.map(|most| tokio::time::Instant::now() + most);
                let first = shard.seen.as_ref().expect("a request is only known by a server that remembers").durable(with);
                match within(until, first).await {
                    Ok(Ok(())) => {}
                    // The first is not yet where an answer could be given
                    // for it: the sender sends again, and is answered then.
                    Ok(Err(crate::seen::NotYet::BeingTaken)) | Err(NoRoom) => return Err(Refusal(StatusCode::SERVICE_UNAVAILABLE, "the same request is being taken: send again".into())),
                    Ok(Err(crate::seen::NotYet::Stopped)) => return Err(Refusal(StatusCode::SERVICE_UNAVAILABLE, "ingest is unavailable".into())),
                }
                m.sent_twice.fetch_add(1, Relaxed);
                m.sent_twice_rows.fetch_add(records, Relaxed);
                took = Took::Before;
            }
        }
    } else {
        counted(m, lane, 0, len, arrived);
    }
    // Taken, and counted against what its workspace may send a second
    // ([`may_send`] asked whether it might, before it was read into).
    if let Some(limits) = &shard.limited {
        limits.took(&lane.workspace, records, len);
    }
    Ok(Some(took))
}

/// A request has waited for as long as one may ([`ServeArgs::max_wait_secs`]).
/// The server is well and its senders are to slow down: 429, where a server
/// that cannot take a request answers 503.
fn no_room(m: &Metrics) -> Refusal {
    m.refused_full.fetch_add(1, Relaxed);
    Refusal(StatusCode::TOO_MANY_REQUESTS, "this server has no room for the request: send again".into())
}

/// The requests looked at at once, whoever sends them: a look may hold a row
/// as large as one may be a few times over, and one at a request that is
/// large itself ([`LARGE_LOOK`]) is alone.
static LOOKS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(2);
const LARGE_LOOK: usize = 16 << 20;

/// [`crate::room::too_large`], of a request whose count does not tell: on a
/// thread of its own, since this one takes other senders' requests and the
/// look may be as long as decoding the request. One that has to wait for
/// those before it waits as long as it may wait for room.
async fn looked_at(shard: &Shard, shape: crate::batch::Shape, payload: Bytes) -> Result<Option<crate::room::TooLarge>, Refusal> {
    let (until, most_of_one) = (shard.max_wait.map(|most| tokio::time::Instant::now() + most), shard.limits.row);
    let look = within(until, LOOKS.acquire_many(if payload.len() > LARGE_LOOK { 2 } else { 1 })).await.map_err(|NoRoom| no_room(&shard.metrics))?.expect("never closed");
    tokio::task::spawn_blocking(move || {
        // Held by the look and not by who waits for it, who may leave.
        let _look = look;
        crate::room::too_large(shape, &payload, most_of_one)
    })
    .await
    .map_err(|_| Refusal(StatusCode::SERVICE_UNAVAILABLE, "ingest is unavailable".into()))
}

/// What became of a request given to [`Shard::append`].
enum Appended {
    /// It is in a segment, and as durable as an answer promises.
    Taken,
    /// The lane's table was closed: nothing was added.
    Closed,
    /// The same request was taken before, and remembered with this:
    /// nothing was added.
    Before(u64),
}

/// Count a request that has been taken, for the server and for its table.
fn counted(m: &Metrics, lane: &Lane, records: u64, bytes: u64, wire_bytes: u64) {
    m.requests.fetch_add(1, Relaxed);
    m.records_in.fetch_add(records, Relaxed);
    m.bytes_in.fetch_add(bytes, Relaxed);
    m.wire_bytes_in.fetch_add(wire_bytes, Relaxed);
    let taken = &lane.taken;
    taken.requests.fetch_add(1, Relaxed);
    taken.records.fetch_add(records, Relaxed);
    taken.bytes.fetch_add(bytes, Relaxed);
    taken.wire_bytes.fetch_add(wire_bytes, Relaxed);
}

async fn ingest_http(req: Request<Incoming>, shard: &Shard, sender: &Sender, signal: Signal) -> Result<Response<RespBody>, Refusal> {
    let content_type = req.headers().get(CONTENT_TYPE).and_then(|v| v.to_str().ok()).unwrap_or("");
    // OTLP over HTTP is protobuf or JSON, and a request is answered in
    // whichever it was sent as.
    let json = is_json(content_type);
    if !json && !content_type.starts_with("application/x-protobuf") {
        return Err(Refusal(StatusCode::UNSUPPORTED_MEDIA_TYPE, "send application/x-protobuf or application/json".into()));
    }
    let encoding = encoding_of(req.headers().get(CONTENT_ENCODING).and_then(|v| v.to_str().ok()))?;
    let named = Named::of(req.headers());
    // Before the body is read: a request that may not be taken costs nothing.
    allowed(shard, req.headers().get(AUTHORIZATION), &named, signal)?;
    let body = read_body(req, shard.limits.body).await?;
    if let Err(over) = may_send(shard, &named, signal) {
        shard.metrics.rejected.fetch_add(1, Relaxed);
        return Ok(refused_limit(json, over));
    }
    if !stored(shard, named.addressed(signal)) {
        shard.metrics.rejected.fetch_add(1, Relaxed);
        return Ok(told_to_wait(json, NOT_STORED, NOT_STORED_SECS));
    }
    if !keeps_up(shard, named.addressed(signal)).await {
        shard.metrics.rejected.fetch_add(1, Relaxed);
        return Ok(told_to_wait(json, BEHIND, BEHIND_SECS));
    }
    let (payload, encoding) = decompress(encoding, body.clone(), shard.limits.decompressed)?;
    let untold = sender.untold(&named, signal);
    if json {
        // JSON is taken as the protobuf it says: that is what the log
        // holds, and what the request is counted by.
        let payload = match crate::otlp_json::to_protobuf(signal, &payload) {
            Ok(payload) => Bytes::from(payload),
            Err(why) => {
                shard.metrics.rejected.fetch_add(1, Relaxed);
                return Ok(refused_json(StatusCode::BAD_REQUEST, &format!("the body is not an export request as JSON: {why}")));
            }
        };
        let (wire, kept) = for_the_log(shard, &payload);
        let took = take_arrived(shard, named.addressed(signal).telling(&untold), wire, kept, payload, body.len() as u64).await?;
        // An export response with nothing to say, unless the request was
        // taken before or something was mended in what the sender sent
        // before.
        let said = say(shard, took, &untold).map_or(Bytes::from_static(b"{}"), |message| partial_success_json(&message));
        return Ok(respond(StatusCode::OK, "application/json", said));
    }
    let took = take_sent(shard, named.addressed(signal).telling(&untold), body, encoding, payload).await?;
    // An empty ExportLogsServiceResponse encodes to zero bytes.
    let said = say(shard, took, &untold).map_or(Bytes::new(), |message| partial_success(&message));
    Ok(respond(StatusCode::OK, "application/x-protobuf", said))
}

pub(crate) fn grpc_response(status: u32, message: &'static str) -> Response<RespBody> {
    grpc_answer(status, message, &[])
}

/// What a request at an address of OTLP over gRPC that does not say it is
/// gRPC is told.
const NOT_GRPC: &str = "this is an address of OTLP over gRPC and takes only a request whose content type says that it is gRPC: send application/grpc, or OTLP over HTTP to /v1/logs, /v1/traces or /v1/metrics";

/// Whether a request at an address of OTLP over gRPC says that it is
/// gRPC: its content type begins `application/grpc`, in any case, as the
/// protocol has every client say (`application/grpc`,
/// `application/grpc+proto`). One that does not is refused before
/// anything else of it is looked at, with 415, which is what the
/// protocol's specification has a server answer; and as plain HTTP, not
/// as a gRPC answer, since whoever sent it does not speak gRPC, and to
/// such a one a gRPC answer's 200 reads as taken.
///
/// The address alone does not say who asks. A browser sends a page's POST
/// of plain bytes to any address without asking ahead, over HTTP/1.1,
/// with no content type or with one of three (`text/plain` and a form's
/// two), whatever site the page is of: a body that is a whole request
/// was taken so, of any page open in a browser that reaches the server.
/// This content type is none of the three, so a browser asks ahead
/// before it sends it, and that asking is answered 404.
fn says_grpc(headers: &HeaderMap) -> bool {
    const GRPC: &[u8] = b"application/grpc";
    headers.get(CONTENT_TYPE).is_some_and(|said| said.as_bytes().get(..GRPC.len()).is_some_and(|begins| begins.eq_ignore_ascii_case(GRPC)))
}

/// A unary call's answer: the response message `said`, which for an export
/// response with nothing to say is no bytes, and the status in trailers.
fn grpc_answer(status: u32, message: &str, said: &[u8]) -> Response<RespBody> {
    let mut trailers = HeaderMap::new();
    trailers.insert("grpc-status", HeaderValue::from(status));
    if let (false, Ok(message)) = (message.is_empty(), HeaderValue::from_str(message)) {
        trailers.insert("grpc-message", message);
    }
    // One length-prefixed response message, then the status trailers.
    let mut framed = Vec::with_capacity(5 + said.len());
    framed.push(0);
    framed.extend_from_slice(&(said.len() as u32).to_be_bytes());
    framed.extend_from_slice(said);
    let body = Full::new(Bytes::from(framed)).with_trailers(std::future::ready(Some(Ok(trailers))));
    let mut resp = Response::new(body.boxed());
    resp.headers_mut().insert(CONTENT_TYPE, HeaderValue::from_static("application/grpc"));
    resp
}

async fn ingest_grpc(req: Request<Incoming>, shard: &Shard, sender: &Sender, signal: Signal) -> Response<RespBody> {
    // Before anything else of the request is looked at: its token, what
    // its workspace may send and its body among that ([`says_grpc`]).
    if !says_grpc(req.headers()) {
        shard.metrics.rejected.fetch_add(1, Relaxed);
        return refused(StatusCode::UNSUPPORTED_MEDIA_TYPE, NOT_GRPC);
    }
    let encoding = req.headers().get("grpc-encoding").and_then(|v| v.to_str().ok()).map(str::to_owned);
    let named = Named::of(req.headers());
    let untold = sender.untold(&named, signal);
    let may = allowed(shard, req.headers().get(AUTHORIZATION), &named, signal);
    let result: Result<Took, Refusal> = async {
        may?;
        // The message plus its five-byte prefix.
        let body = read_body(req, shard.limits.grpc_message + 5).await?;
        may_send(shard, &named, signal).map_err(|_| Refusal(StatusCode::TOO_MANY_REQUESTS, SENT_WHAT_IT_MAY.into()))?;
        if !stored(shard, named.addressed(signal)) {
            return Err(Refusal(StatusCode::TOO_MANY_REQUESTS, NOT_STORED.into()));
        }
        if !keeps_up(shard, named.addressed(signal)).await {
            return Err(Refusal(StatusCode::TOO_MANY_REQUESTS, BEHIND.into()));
        }
        if body.len() < 5 {
            return Err(Refusal(StatusCode::BAD_REQUEST, "missing gRPC message".into()));
        }
        let compressed = body[0] == 1;
        let len = u32::from_be_bytes(body[1..5].try_into().unwrap()) as usize;
        if body.len() != 5 + len {
            return Err(Refusal(StatusCode::BAD_REQUEST, "gRPC message length mismatch".into()));
        }
        let message = body.slice(5..);
        // A set flag with no usable grpc-encoding cannot be decoded.
        let encoding = if compressed { encoding_of(encoding.as_deref().or(Some("unknown")))? } else { Encoding::Identity };
        let (payload, encoding) = decompress(encoding, message.clone(), shard.limits.grpc_message)?;
        take_sent(shard, named.addressed(signal).telling(&untold), message, encoding, payload).await
    }
    .await;
    match result {
        // Saying that it was taken before, if it was, and what was mended
        // in what the sender sent before, if anything was.
        Ok(took) => match say(shard, took, &untold) {
            Some(message) => grpc_answer(0, "", &partial_success(&message)),
            None => grpc_response(0, ""),
        },
        Err(Refusal(status, why)) => {
            shard.metrics.rejected.fetch_add(1, Relaxed);
            grpc_answer(grpc_status(status), &why, &[])
        }
    }
}

async fn handle(req: Request<Incoming>, shard: Arc<Shard>, sender: Arc<Sender>) -> Result<Response<RespBody>, Infallible> {
    // The endpoint says which kind of telemetry a request is. A server of
    // one table has only its own kind's.
    let posted = (req.method() == Method::POST).then(|| Signal::of_path(req.uri().path())).flatten();
    let posted = posted.filter(|(signal, _)| shard.tables.is_some() || shard.own.shape.signal() == *signal);
    let resp = match posted {
        Some((signal, false)) => {
            // A request sent as JSON is refused in JSON.
            let json = req.headers().get(CONTENT_TYPE).and_then(|v| v.to_str().ok()).is_some_and(is_json);
            match ingest_http(req, &shard, &sender, signal).await {
                Ok(resp) => resp,
                Err(Refusal(status, why)) => {
                    shard.metrics.rejected.fetch_add(1, Relaxed);
                    match json {
                        true => refused_json(status, &why),
                        false => refused(status, why.into_owned()),
                    }
                }
            }
        }
        Some((signal, true)) => ingest_grpc(req, &shard, &sender, signal).await,
        None => match (req.method(), req.uri().path()) {
            (&Method::GET, "/stats") => {
                let body = serde_json::to_vec(&shard.metrics.snapshot()).unwrap_or_default();
                respond(StatusCode::OK, "application/json", body)
            }
            (&Method::GET, "/metrics") => {
                let text = metrics_text(&shard, req.headers().get(AUTHORIZATION).map(HeaderValue::as_bytes));
                respond(StatusCode::OK, "text/plain; version=0.0.4", text)
            }
            (&Method::GET, "/heap") => respond(StatusCode::OK, "text/plain", crate::heap::sites(80)),
            (&Method::GET, "/heap/allocator") => respond(StatusCode::OK, "application/json", crate::heap::allocator()),
            // Only of a server started to be looked into, by POST, and
            // not for a page ([`collects`]); any other request for this
            // address is one for none of the server's. It is for looking
            // into a server: the allocator is asked by one thread at a
            // time, so a second such request that comes while the first
            // is answered waits for the whole of that asking where it
            // stands, on its shard's thread, which answers nothing else
            // meanwhile. (Were it not held so, it would pass the
            // allocator's arenas over and return at once.)
            _ if collects(&req, crate::heap::counting()) => {
                // What it counts as held does not fall on Linux when it
                // gives back ([`crate::heap::collect`]): its own count of
                // what it has given back says what this call did.
                let gave = crate::heap::given_back_bytes();
                let (before, after) = crate::heap::collect(crate::heap::Give::All);
                let gave = crate::heap::given_back_bytes().saturating_sub(gave);
                respond(StatusCode::OK, "text/plain", format!("the allocator held {before} bytes, and after this thread let go {after}; by its own count it gave back {gave} bytes to the system meanwhile\n"))
            }
            (&Method::GET, "/healthz") => text(StatusCode::OK, "ok"),
            // Alive is not ready: see [`Tables::make_ready`].
            (&Method::GET, "/readyz") if shard.tables.as_ref().is_none_or(|tables| tables.ready.load(Relaxed)) => text(StatusCode::OK, "ok"),
            (&Method::GET, "/readyz") => text(StatusCode::SERVICE_UNAVAILABLE, "waiting for the catalog"),
            _ => text(StatusCode::NOT_FOUND, "not found"),
        },
    };
    Ok(resp)
}

fn ingest_thread(
    id: usize,
    shard: Arc<Shard>,
    mut conns: mpsc::UnboundedReceiver<std::net::TcpStream>,
) -> Result<std::thread::JoinHandle<()>> {
    Ok(std::thread::Builder::new().name(format!("ingest-{id}")).spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().expect("ingest runtime");
        rt.block_on(async move {
            let ticker_shard = shard.clone();
            let tick = (shard.max_segment_age / 4).max(Duration::from_millis(20));
            let ticker = tokio::spawn(async move {
                let mut interval = tokio::time::interval(tick);
                loop {
                    interval.tick().await;
                    ticker_shard.seal_if_old().await;
                }
            });

            let mut server = auto::Builder::new(TokioExecutor::new());
            server
                .http2()
                .initial_stream_window_size(8 << 20)
                .initial_connection_window_size(32 << 20)
                .max_frame_size(1 << 20);
            // What tells the connections that the server is leaving, and
            // what is closed once the last of them has ended.
            let (leave, leaving) = watch::channel(false);
            let (open, mut all_ended) = mpsc::channel::<()>(1);
            while let Some(stream) = conns.recv().await {
                let Ok(stream) = tokio::net::TcpStream::from_std(stream) else { continue };
                let _ = stream.set_nodelay(true);
                let shard = shard.clone();
                let server = server.clone();
                let (leaving, open) = (leaving.clone(), open.clone());
                shard.metrics.connections.fetch_add(1, Relaxed);
                tokio::spawn(async move {
                    let (age, metrics) = (shard.max_connection_age.map(about), shard.metrics.clone());
                    // What the connection's sender is still to be told.
                    let sender = Arc::new(Sender::default());
                    if serve_one(&server, stream, move |req| handle(req, shard.clone(), sender.clone()), age, leaving).await {
                        metrics.connections_aged.fetch_add(1, Relaxed);
                    }
                    drop(open);
                });
            }
            // The acceptor has stopped. The connections are asked to end
            // and the requests under way on them are answered, so that
            // nothing is acknowledged after what is open has been handed
            // over.
            let _ = leave.send(true);
            drop(open);
            let _ = tokio::time::timeout(LEAVE, all_ended.recv()).await;
            ticker.abort();
            shard.seal_now().await;
            // A segment that found the workers' queue full is on a task of
            // its own, which this thread's end would take with it.
            while shard.metrics.segments_handing.load(Relaxed) > 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        });
    })?)
}

/// What a server has before it takes a connection: the engine of its own
/// table, with what an earlier run left of it in the log given to it, the
/// tables requests may name, and a shard for each ingest thread.
fn begin(args: &ServeArgs, metrics: &Arc<Metrics>) -> Result<(Engine, Option<Arc<Tables>>, Vec<Arc<Shard>>)> {
    // It is for the server's own table: of those that requests name it would make every one anew that the catalog has lost.
    let own = args.tables_root.is_none() || !matches!(args.engine.sink, SinkSpec::Null);
    anyhow::ensure!(own || !args.engine.make_over_old_files, "--make-over-old-files is for one table, and this server has none of its own: take it out of the server's settings, and make the table that is meant with siglake create-table and --make-over-old-files");
    // What this server holds a request to, for what a start finds in a log
    // it cannot follow frame after frame.
    let most = crate::wal::Most::of(args.max_body_mb << 20, args.max_decompressed_mb << 20, args.max_grpc_message_mb << 20, args.max_request_rows, args.segment_mb << 20);
    let log = match args.wal() {
        Some(dir) => Some(crate::wal::log_name(dir)?),
        None => None,
    };
    let shared = match args.tables_root.is_some() {
        true => Some(Shared::new(&args.engine, metrics)?),
        false => None,
    };
    // What the server remembers of the requests it takes, and the seed of
    // its own table's keys: from the name of its log, or without a log one
    // that lasts as long as what is remembered does.
    let seen = (args.remember_requests > 0).then(|| Arc::new(crate::seen::Seen::new(args.remember_requests, args.remember_requests_most)));
    crate::seen::WINDOW_SECS.store(args.remember_requests, Relaxed);
    let seed = crate::seen::seed(log.as_deref().unwrap_or("the server's own table"));
    let log = log.zip(args.wal()).map(|(name, dir)| Log { name, dir: dir.to_path_buf(), stop_at_another: args.wal_stop_at_another_record });
    let given = || anyhow::Ok((Tokens::named(args.tokens.as_deref())?, crate::limits::Limits::named(args.limits.as_deref())?));
    let looked_at = args.looks_first().then(given).transpose()?;
    let engine = Engine::start_shared(&args.engine, metrics.clone(), log, shared.as_ref(), None)?;
    let threads = args.ingest_threads.max(1);
    let (may_use, of_a_group) = crate::metrics::memory_and_whence();
    // A permit a MiB of what the segments hold.
    let budget = requests_budget_mib(threads, args.engine.workers, args.segment_mb, args.max_segments, may_use);
    let permits = Arc::new(Semaphore::new(budget));
    let held = permits.clone();
    engine.held().requests(move || ((budget - held.available_permits().min(budget)) * PERMIT_BYTES) as u64);
    eprintln!("{}", memory_line(may_use, of_a_group, engine.held().most_mib(), kept_for_merges(args, engine.merges()), budget));

    // Replay what an earlier run acknowledged but did not commit, before
    // taking new traffic.
    if let Some(dir) = args.wal() {
        // What earlier starts kept of damaged files, and nobody has
        // cleared: it shows for as long as it is there. Not a copy one of
        // them was stopped in the middle of.
        crate::wal::clear_copies(dir);
        metrics.wal_damaged_kept_bytes.store(crate::wal::damaged_kept_bytes(dir), Relaxed);
        replay(&engine, dir, args.engine.shape, metrics, seen.as_deref(), &crate::wal::AtDamage { stop: args.wal_stop_at_damage, root: dir.clone(), most })?;
    }
    // One log writer thread an ingest thread, for the server's own log and
    // for those of the tables its requests name.
    let wal_threads: Vec<WalThread> = match args.wal() {
        Some(_) => (0..threads).map(|id| WalThread::spawn(id, args.wal_sync, metrics.clone())).collect::<Result<_>>()?,
        None => Vec::new(),
    };
    // An answer to a request sent again waits for the sync of the first,
    // which is in the log of whichever thread took it.
    if let Some(seen) = &seen {
        seen.logs(wal_threads.iter().map(WalThread::synced).collect());
    }
    let tables = match (&args.tables_root, shared) {
        (Some(root), Some(shared)) => {
            let tables = Tables {
                root: root.clone(),
                template: EngineArgs { make_over_old_files: false, ..args.engine.clone() },
                wal: args.wal().map(|dir| (dir.clone(), args.wal_sync)),
                stop_at_damage: args.wal_stop_at_damage,
                stop_at_another: args.wal_stop_at_another_record,
                most,
                wal_threads: wal_threads.clone(),
                seen: seen.clone(),
                max: args.max_tables,
                threads,
                metrics: metrics.clone(),
                shared,
                open: Mutex::new(HashMap::new()),
                taken: Default::default(),
                idle: (args.table_idle_secs > 0.0).then(|| Duration::from_secs_f64(args.table_idle_secs)),
                evict: Duration::from_secs_f64(args.table_evict_secs.max(0.0)),
                make: args.new_tables,
                asked: Default::default(),
                said_shut: Default::default(),
                told: Default::default(),
                wake: std::sync::Condvar::new(),
                closer: Default::default(),
                ready: AtomicBool::new(false),
                damaged: Default::default(),
                unopened: Default::default(),
            };
            // With the catalog away no table can be opened: the server
            // starts all the same, and opens them when it is back.
            match tables.reopen(true) {
                Ok(()) => {}
                Err(err) if crate::catalog::away(&err) => eprintln!("{}", away_at_start(&err)),
                Err(err) => return Err(err),
            }
            let tables = Arc::new(tables);
            let weak = Arc::downgrade(&tables);
            let closer = std::thread::Builder::new().name("tables-closer".into()).spawn(move || Tables::close_idle(weak))?;
            *tables.closer.lock().expect("the closer of tables") = Some(closer);
            let weak = Arc::downgrade(&tables);
            std::thread::Builder::new().name("tables-ready".into()).spawn(move || Tables::make_ready(weak))?;
            Some(tables)
        }
        _ => None,
    };

    let (tokens, limited) = looked_at.map_or_else(given, Ok)?;
    // The table's namespace in the catalog, when it is kept in one.
    let own_workspace = args.engine.catalog_table.as_deref().and_then(|name| name.split_once('.')).map_or(DEFAULT_WORKSPACE, |(namespace, _)| namespace).to_string();
    let mut shards = Vec::with_capacity(threads);
    for id in 0..threads {
        let wal = match (args.wal(), wal_threads.get(id)) {
            (Some(dir), Some(thread)) => Some(thread.writer(dir.join(format!("shard-{id:02}")))?),
            _ => None,
        };
        let shard = Arc::new(Shard {
            id,
            own: Arc::new(Lane { state: Mutex::new(ShardState { open: None, next_id: 0 }), sender: engine.sender(), wal, closed: AtomicBool::new(false), used: Default::default(), shape: args.engine.shape, taken: Default::default(), workspace: Arc::from(own_workspace.as_str()), seed }),
            own_nowhere: tables.is_some() && matches!(args.engine.sink, SinkSpec::Null),
            tables: tables.clone(),
            named: std::sync::Mutex::new(HashMap::new()),
            permits: permits.clone(),
            budget: budget as u32,
            segment_bytes: args.segment_mb << 20,
            max_segment_age: Duration::from_secs_f64(args.max_segment_age_secs),
            limits: Limits {
                body: args.max_body_mb << 20,
                decompressed: args.max_decompressed_mb << 20,
                grpc_message: args.max_grpc_message_mb << 20,
                rows: args.max_request_rows,
                row: (args.max_row_mb << 20).min(crate::room::ROW_BYTES),
            },
            metrics: metrics.clone(),
            tokens: tokens.clone(),
            limited: limited.clone(),
            seen: seen.clone(),
            own_workspace: own_workspace.clone(),
            max_connection_age: (args.max_connection_age_secs > 0.0).then(|| Duration::from_secs_f64(args.max_connection_age_secs)),
            max_wait: (args.max_wait_secs > 0.0).then(|| Duration::from_secs_f64(args.max_wait_secs)),
            logged: args.wal().is_some(),
        });
        shards.push(shard);
    }
    Ok((engine, tables, shards))
}

/// The most MiB of the log that rows not yet committed may have behind them,
/// and the line that says so at the start: as told (`--max-uncommitted-mb`);
/// or, told nothing, half of what the log's disk has for it, `start` being
/// what is free there and what the log holds already. Not of the disk's
/// size: on a disk that other data fills, half of the size may be more than
/// is free, and the log would fill the disk before any request waits.
fn uncommitted_bound(told: Option<usize>, start: Option<(u64, u64)>) -> (Option<usize>, String) {
    const SAYS: &str = "rows stored and not yet committed may have";
    match (told, start) {
        (None, Some((free, held))) => {
            let most = (((free + held) / 2) >> 20).max(1) as usize;
            let said = format!(
                "{SAYS} {most} MiB of the log behind them: half of the {} MiB its disk has for it, {} free and {} of the log's own (--max-uncommitted-mb)",
                (free + held) >> 20,
                free >> 20,
                held >> 20
            );
            (Some(most), said)
        }
        (told, _) => (told, format!("{SAYS} {} MiB of the log behind them", told.unwrap_or(crate::sink::Waiting::MIB))),
    }
}

/// How much of the log may be behind rows not yet committed: told nothing,
/// half of what the log's disk has for it now ([`uncommitted_bound`]), set in
/// `args` and said. And, where there is a log, what it may come to on its
/// disk, which what merges and folds put by there leaves it: what its rows
/// not yet committed may have behind them, what its requests in no batch yet
/// and its workers' open batches may come to, as `begin` holds them, and what
/// its disk had for it, of which a sixteenth is kept.
fn bound_the_log(args: &mut ServeArgs, mut say: impl FnMut(String)) -> Option<crate::merge::Reserve> {
    let start = args.wal().and_then(|dir| crate::wal::at_start(dir));
    let (most, said) = uncommitted_bound(args.engine.max_uncommitted_mb, start);
    args.engine.max_uncommitted_mb = most;
    say(said);
    args.wal()?;
    let requests = requests_budget_mib(args.ingest_threads.max(1), args.engine.workers, args.segment_mb, args.max_segments, crate::metrics::memory_and_whence().0);
    let batch_mb = args.engine.batch_mb.unwrap_or_else(|| crate::engine::batch_mb_for(args.engine.workers, crate::metrics::memory_bytes()));
    Some(crate::merge::Reserve {
        most: (args.engine.max_uncommitted_mb.unwrap_or(crate::sink::Waiting::MIB) as u64) << 20,
        start: start.map_or(0, |(free, held)| free + held),
        unplaced: (requests as u64) << 20,
        batches: ((batch_mb * args.engine.workers) as u64) << 20,
    })
}

pub fn run_serve(mut args: ServeArgs) -> Result<()> {
    // Before anything of the log is read or deleted, and until the last
    // commit of this run has let go of what it covers: this server alone
    // has the log's directory.
    let _held = match args.wal() {
        Some(dir) => crate::wal::hold_dir(dir)?,
        None => None,
    };
    // How much of the log may be behind rows not yet committed, where
    // nobody said: half of what its disk has for it now.
    let reserve = bound_the_log(&mut args, |line| eprintln!("{line}"));
    let metrics = Arc::new(Metrics::default());
    // What merges and folds put by on the log's disk leaves the log its room.
    if let (Some(dir), Some(reserve)) = (args.wal(), reserve) {
        crate::merge::set_beside_log(dir, reserve, metrics.clone());
    }
    // What an earlier run wrote to the file of the counters is taken away
    // once the tables are open, and before the port is asked for.
    let counters = |emptied: bool| match &args.stats_log {
        Some(path) => std::fs::OpenOptions::new().write(true).create(true).truncate(emptied).open(path).with_context(|| format!("create {}", path.display())).map(Some),
        None => Ok(None),
    };
    let looked_at = if args.looks_first() { counters(false)? } else { None };
    let (engine, tables, shards) = begin(&args, &metrics)?;
    let threads = shards.len();
    let mut conn_txs = Vec::with_capacity(threads);
    let mut handles = Vec::with_capacity(threads);
    for (id, shard) in shards.into_iter().enumerate() {
        let (tx, rx) = mpsc::unbounded_channel();
        conn_txs.push(tx);
        handles.push(ingest_thread(id, shard, rx)?);
    }

    let stats_log = match looked_at {
        Some(file) => {
            // A pipe or a terminal has no length to take away.
            if file.metadata()?.is_file() {
                file.set_len(0)?;
            }
            Some(file)
        }
        None => counters(true)?,
    };
    let reporter = spawn_reporter(metrics.clone(), Duration::from_secs(1), stats_log);
    if let Some(dir) = args.wal() {
        watch_damaged(metrics.clone(), dir.clone(), reporter.clone(), Duration::from_secs(30))?;
    }

    let acceptor = tokio::runtime::Builder::new_current_thread().enable_all().build()?;
    acceptor.block_on(async {
        let listener = TcpListener::bind(args.listen).await.with_context(|| format!("bind {}", args.listen))?;
        eprintln!(
            "siglake listening on {} ({threads} ingest threads, {} workers, wal {})",
            args.listen,
            args.engine.workers,
            match args.wal() {
                Some(dir) => format!("{} sync={:?}", dir.display(), args.wal_sync),
                None => "off".to_string(),
            }
        );
        let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        let mut next = 0usize;
        loop {
            tokio::select! {
                accepted = listener.accept() => {
                    let Ok((stream, _)) = accepted else { continue };
                    let Ok(stream) = stream.into_std() else { continue };
                    let _ = conn_txs[next % threads].send(stream);
                    next += 1;
                }
                _ = tokio::signal::ctrl_c() => break,
                _ = sigterm.recv() => break,
            }
        }
        Ok::<_, anyhow::Error>(())
    })?;

    let told = Instant::now();
    eprintln!("shutting down: sealing segments and flushing workers");
    // No merge begins from here on: the stop would wait for it.
    metrics.leaving.store(true, Relaxed);
    let says = StopSays::begin(metrics.clone(), Duration::from_secs(2), Duration::from_secs(10), |said| eprintln!("{said}"));
    drop(conn_txs);
    for h in handles {
        let _ = h.join();
    }
    says.answered();
    let named = tables.map(|tables| tables.shutdown());
    engine.shutdown()?;
    if let Some(named) = named {
        named?;
    }
    drop(says);
    eprintln!("stopped, {:.1} s after it was told to: every table is let go", told.elapsed().as_secs_f64());
    reporter.store(true, Relaxed);
    eprintln!("final: {}", serde_json::to_string(&metrics.snapshot())?);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::iceberg::Whose;
    use http_body_util::Empty;

    #[test]
    fn the_allocator_is_told_to_give_back_by_a_post_that_bears_no_origin_and_by_nothing_else() {
        let asked = |method: Method, path: &str, more: &[(&str, &str)]| {
            let request = more.iter().fold(Request::builder().method(method).uri(path), |request, (name, value)| request.header(*name, *value));
            request.body(()).unwrap()
        };
        // As a person asks it by hand, of a server started to be looked into.
        assert!(collects(&asked(Method::POST, "/heap/collect", &[]), true));
        assert!(collects(&asked(Method::POST, "/heap/collect?now", &[("content-length", "0"), ("authorization", "Bearer all of it")]), true));
        // Not by GET, which a browser makes of any address a page names, nor by any other method: such a request is one for no address of the server's.
        for method in [Method::GET, Method::HEAD, Method::OPTIONS, Method::PUT, Method::DELETE] {
            assert!(!collects(&asked(method.clone(), "/heap/collect", &[]), true), "{method}");
        }
        // Not by a form's POST from a page, which a browser sends without asking ahead and with the page's origin; whatever the origin says.
        for origin in ["https://evil.example", "http://127.0.0.1:4318", "null", ""] {
            assert!(!collects(&asked(Method::POST, "/heap/collect", &[("origin", origin), ("content-type", "application/x-www-form-urlencoded")]), true), "{origin:?}");
        }
        // Not of a server that was not started to be looked into, and at no other address.
        assert!(!collects(&asked(Method::POST, "/heap/collect", &[]), false));
        for path in ["/heap", "/heap/allocator", "/heap/collect/", "/heap/collect/now", "/v1/logs", "/"] {
            assert!(!collects(&asked(Method::POST, path, &[]), true), "{path}");
        }
    }

    /// The address of a server of `shard` that takes one connection and
    /// answers it as the server answers one ([`handle`]).
    async fn serving(shard: &Arc<Shard>) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let shard = shard.clone();
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let sender = Arc::new(Sender::default());
            let _ = auto::Builder::new(TokioExecutor::new()).serve_connection(TokioIo::new(stream), service_fn(move |req| handle(req, shard.clone(), sender.clone()))).await;
        });
        addr
    }

    /// What the server of `shard` answers to a request of HTTP/1.1 that
    /// is written to it as it stands here, `first` and then `lines`, on a
    /// connection of its own: the answer's first line and its headers, in
    /// small letters, and its body. The request asks that the connection
    /// be ended after the answer, and nothing of a body is sent with it:
    /// what a line says of one is all the server has of it.
    async fn answer_to(shard: &Arc<Shard>, first: &str, lines: &[&str]) -> (String, String) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let addr = serving(shard).await;
        let request = format!("{first} HTTP/1.1\r\nhost: {addr}\r\n{}connection: close\r\n\r\n", lines.iter().map(|line| format!("{line}\r\n")).collect::<String>());
        let whole = async {
            let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
            stream.write_all(request.as_bytes()).await.unwrap();
            let mut whole = Vec::new();
            stream.read_to_end(&mut whole).await.unwrap();
            String::from_utf8_lossy(&whole).into_owned()
        };
        let whole = tokio::time::timeout(Duration::from_secs(30), whole).await.expect("an answer");
        let (head, body) = whole.split_once("\r\n\r\n").unwrap_or_else(|| panic!("{first}: no whole answer: {whole:?}"));
        (head.to_ascii_lowercase(), body.to_string())
    }

    /// One POST to the server of `shard`, on a connection of its own that
    /// is answered as the server answers one ([`handle`]): over HTTP/2
    /// where `http2`, and else over HTTP/1.1. Gives the status, the
    /// reply's content type, its body, and the status gRPC has in the
    /// trailers where there is one.
    async fn posted(shard: &Arc<Shard>, http2: bool, path: &str, headers: &[(&str, &str)], body: Bytes) -> (StatusCode, String, Bytes, Option<String>) {
        let addr = serving(shard).await;
        let request = Request::post(format!("http://{addr}{path}")).header("host", addr.to_string());
        let request = headers.iter().fold(request, |request, (name, value)| request.header(*name, *value)).body(Full::new(body)).unwrap();
        let answered = async {
            let stream = tokio::net::TcpStream::connect(addr).await.unwrap();
            let response = if http2 {
                let (mut sender, conn) = hyper::client::conn::http2::Builder::new(TokioExecutor::new()).handshake(TokioIo::new(stream)).await.unwrap();
                tokio::spawn(conn);
                sender.send_request(request).await.unwrap()
            } else {
                let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream)).await.unwrap();
                tokio::spawn(conn);
                sender.send_request(request).await.unwrap()
            };
            let status = response.status();
            let said_as = response.headers().get(CONTENT_TYPE).map(|said| said.to_str().unwrap().to_string()).unwrap_or_default();
            let said = response.into_body().collect().await.unwrap();
            let grpc = said.trailers().and_then(|trailers| trailers.get("grpc-status")).map(|status| status.to_str().unwrap().to_string());
            (status, said_as, said.to_bytes(), grpc)
        };
        tokio::time::timeout(Duration::from_secs(30), answered).await.expect("an answer")
    }

    #[test]
    fn the_grpc_addresses_take_only_what_says_it_is_grpc_and_no_row_of_what_a_page_can_send() {
        use crate::batch::Shape;
        let dir = scratch("grpc-says");
        let root = format!("file://{}", dir.join("root").display());
        let (metrics, engine, tables, shard) = begun(&["--sink", "null", "--no-wal", "--tables-root", &root, "--new-tables"]);
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        // One message as gRPC frames it: not compressed, its length, and the export request.
        let framed = |message: &Bytes| {
            let mut framed = vec![0];
            framed.extend_from_slice(&(message.len() as u32).to_be_bytes());
            framed.extend_from_slice(message);
            Bytes::from(framed)
        };
        let kinds = [(Signal::Logs, logs(2)), (Signal::Traces, spans(2)), (Signal::Metrics, points(2))];
        rt.block_on(async {
            for (signal, message) in &kinds {
                let (path, body) = (signal.routes().1, framed(message));
                // What a browser sends for a page of any site without asking ahead: a POST over HTTP/1.1 with the page's origin and with no
                // content type or one of three. Each with a body that is a whole request, which was taken: refused as no gRPC, with 415 and
                // in plain words, not as a gRPC answer.
                for content_type in [None, Some("text/plain"), Some("text/plain;charset=UTF-8"), Some("application/x-www-form-urlencoded"), Some("multipart/form-data; boundary=x")] {
                    let headers: Vec<(&str, &str)> = [("origin", "https://evil.example")].into_iter().chain(content_type.map(|said| ("content-type", said))).collect();
                    let (status, said_as, said, grpc) = posted(&shard, false, path, &headers, body.clone()).await;
                    assert_eq!((status, said_as.as_str(), grpc), (StatusCode::UNSUPPORTED_MEDIA_TYPE, "text/plain", None), "{path} {content_type:?}");
                    assert!(String::from_utf8_lossy(&said).contains("send application/grpc"), "{path} {content_type:?}: {said:?}");
                }
                // Nor is OTLP over HTTP taken at this address, nor anything over HTTP/2 that does not say it is gRPC, nor what only ends so.
                for (http2, content_type) in [(false, "application/x-protobuf"), (false, "application/json"), (true, "text/plain"), (true, "application/x-protobuf"), (true, "text/application/grpc")] {
                    assert_eq!(posted(&shard, http2, path, &[("content-type", content_type)], body.clone()).await.0, StatusCode::UNSUPPORTED_MEDIA_TYPE, "{path} {content_type}");
                }
            }
            // No row of any of it was taken, and each refusal was counted.
            assert_eq!((metrics.records_in.load(Relaxed), metrics.rejected.load(Relaxed)), (0, 30));
            // What says it is gRPC is taken as before: as the protocol has every client say it, with what may follow it, in any case.
            for (signal, message) in &kinds {
                for content_type in ["application/grpc", "application/grpc+proto", "Application/gRPC"] {
                    let (status, said_as, _, grpc) = posted(&shard, true, signal.routes().1, &[("content-type", content_type), ("te", "trailers")], framed(message)).await;
                    assert_eq!((status, said_as.as_str(), grpc.as_deref()), (StatusCode::OK, "application/grpc", Some("0")), "{content_type}");
                }
            }
            shard.seal_now().await;
        });
        assert_eq!((metrics.records_in.load(Relaxed), metrics.rejected.load(Relaxed)), (18, 30));
        // Every connection of the test is let go of before the server is.
        drop(rt);
        drop(shard);
        tables.unwrap().shutdown().unwrap();
        engine.shutdown().unwrap();
        // The tables hold the rows of what said it was gRPC, and no row of anything else.
        assert_eq!(rows_of(&dir.join("root/default/logs"), Shape::Otel), Some(6));
        assert_eq!(rows_of(&dir.join("root/default/traces"), Shape::Traces), Some(6));
        assert_eq!(rows_of(&dir.join("root/default/metrics"), Shape::Metrics), Some(6));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn otlp_over_http_takes_no_row_of_what_a_page_can_send_unasked_and_what_a_browser_asks_ahead_is_answered_404() {
        use crate::batch::Shape;
        let dir = scratch("http-says");
        let root = format!("file://{}", dir.join("root").display());
        let (metrics, engine, tables, shard) = begun(&["--sink", "null", "--no-wal", "--tables-root", &root, "--new-tables"]);
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let kinds = [(Signal::Logs, logs(2)), (Signal::Traces, spans(2)), (Signal::Metrics, points(2))];
        // One log record, as OTLP has a request in JSON.
        let json = Bytes::from_static(br#"{"resourceLogs":[{"scopeLogs":[{"logRecords":[{"timeUnixNano":"1700000000000000000","body":{"stringValue":"a page's"}}]}]}]}"#);
        rt.block_on(async {
            // What a browser sends for a page of another site without asking ahead: a POST with the page's origin and with no content type or
            // one of three. Each with a body that is a whole export request, which is taken where it says what it is: refused for what it
            // says (415), over HTTP/1.1 as a browser sends it and over HTTP/2 all the same.
            let unasked = [None, Some("text/plain"), Some("text/plain;charset=UTF-8"), Some("application/x-www-form-urlencoded"), Some("multipart/form-data; boundary=x")];
            let from_a_page = |content_type: Option<&'static str>| [("origin", "https://evil.example")].into_iter().chain(content_type.map(|said| ("content-type", said))).collect::<Vec<_>>();
            for (signal, message) in &kinds {
                let path = signal.routes().0;
                for content_type in unasked {
                    for http2 in [false, true] {
                        let (status, said_as, said, _) = posted(&shard, http2, path, &from_a_page(content_type), message.clone()).await;
                        assert_eq!((status, said_as.as_str()), (StatusCode::UNSUPPORTED_MEDIA_TYPE, "text/plain"), "{path} {content_type:?} {http2}");
                        assert!(String::from_utf8_lossy(&said).contains("send application/x-protobuf or application/json"), "{path} {content_type:?}: {said:?}");
                    }
                }
            }
            // A request written as JSON is text, and a page may post text: under no content type a page may send unasked is it read as JSON.
            for content_type in unasked {
                assert_eq!(posted(&shard, false, "/v1/logs", &from_a_page(content_type), json.clone()).await.0, StatusCode::UNSUPPORTED_MEDIA_TYPE, "{content_type:?}");
            }
            // No row of any of it was taken, and each refusal was counted.
            assert_eq!((metrics.records_in.load(Relaxed), metrics.rejected.load(Relaxed)), (0, 35));
            // The same bodies are taken where they say what they are, so it was for the content type that they were refused.
            for (signal, message) in &kinds {
                let (status, said_as, _, _) = posted(&shard, false, signal.routes().0, &[("content-type", "application/x-protobuf")], message.clone()).await;
                assert_eq!((status, said_as.as_str()), (StatusCode::OK, "application/x-protobuf"), "{}", signal.routes().0);
            }
            let (status, said_as, _, _) = posted(&shard, false, "/v1/logs", &[("content-type", "application/json; charset=utf-8")], json.clone()).await;
            assert_eq!((status, said_as.as_str()), (StatusCode::OK, "application/json"));
            // What a browser asks ahead of a request it does not send unasked (JSON, protobuf or gRPC to another site): an OPTIONS that says
            // what the request would be. It is answered 404 at every address, with no header that allows a page anything, and the browser
            // then sends nothing.
            for path in ["/v1/logs", "/v1/traces", "/v1/metrics", Signal::Logs.routes().1, "/stats", "/metrics", "/heap/collect", "/"] {
                let (head, _) = answer_to(&shard, &format!("OPTIONS {path}"), &["origin: https://evil.example", "access-control-request-method: POST", "access-control-request-headers: content-type"]).await;
                assert!(head.starts_with("http/1.1 404 ") && !head.contains("access-control-"), "{path}: {head}");
            }
            // And what a page of another site has a browser fetch is answered as anyone is, with nothing that lets the page read the answer.
            for path in ["/stats", "/metrics", "/healthz"] {
                let (head, _) = answer_to(&shard, &format!("GET {path}"), &["origin: https://evil.example"]).await;
                assert!(head.starts_with("http/1.1 200 ") && !head.contains("access-control-"), "{path}: {head}");
            }
            shard.seal_now().await;
        });
        assert_eq!((metrics.records_in.load(Relaxed), metrics.rejected.load(Relaxed)), (7, 35));
        // Every connection of the test is let go of before the server is.
        drop(rt);
        drop(shard);
        tables.unwrap().shutdown().unwrap();
        engine.shutdown().unwrap();
        // The tables hold the rows of what said what it was, and no row of anything else.
        assert_eq!(rows_of(&dir.join("root/default/logs"), Shape::Otel), Some(3));
        assert_eq!(rows_of(&dir.join("root/default/traces"), Shape::Traces), Some(2));
        assert_eq!(rows_of(&dir.join("root/default/metrics"), Shape::Metrics), Some(2));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn what_does_not_say_it_is_grpc_is_refused_at_a_grpc_address_before_its_token_and_before_its_body() {
        let dir = scratch("grpc-first");
        std::fs::create_dir_all(&dir).unwrap();
        let (root, file) = (format!("file://{}", dir.join("root").display()), dir.join("tokens.json"));
        std::fs::write(&file, r#"{"tokens": [{"name": "senders", "token": "s-1", "send": ["default"]}]}"#).unwrap();
        // A server that asks for a token, and takes a message of 1 MiB at the most.
        let (metrics, engine, tables, shard) = begun(&["--sink", "null", "--no-wal", "--tables-root", &root, "--new-tables", "--tokens", file.to_str().unwrap(), "--max-grpc-message-mb", "1"]);
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let path = Signal::Logs.routes().1;
        // One message as gRPC frames it, and a body longer than a message with its five bytes before it may be.
        let message = logs(2);
        let mut framed = vec![0];
        framed.extend_from_slice(&(message.len() as u32).to_be_bytes());
        framed.extend_from_slice(&message);
        let (framed, long) = (Bytes::from(framed), Bytes::from(vec![0; (1 << 20) + 6]));
        rt.block_on(async {
            // What says that it is gRPC is held to the token and to the length, and is told of either as gRPC tells it: in a reply of 200,
            // by the status in its trailers (16 without a token, 8 for its length). With its token it is taken.
            let grpc = [("content-type", "application/grpc"), ("te", "trailers")];
            let with_its_token: Vec<(&str, &str)> = grpc.into_iter().chain([("authorization", "Bearer s-1")]).collect();
            for (headers, body, told) in [(&grpc[..], &framed, "16"), (&with_its_token[..], &long, "8"), (&with_its_token[..], &framed, "0")] {
                let (status, said_as, _, in_trailers) = posted(&shard, true, path, headers, body.clone()).await;
                assert_eq!((status, said_as.as_str(), in_trailers.as_deref()), (StatusCode::OK, "application/grpc", Some(told)));
            }
            assert_eq!((metrics.records_in.load(Relaxed), metrics.rejected.load(Relaxed)), (2, 2));
            // What does not say so is refused for that before anything else of it is looked at: with 415 and in plain words, as no gRPC
            // answer, whatever token it bears or none, and whatever its length. So a page's POST is never asked for a token there, and
            // nothing of its body is waited for.
            for bearer in [None, Some("Bearer nobody's"), Some("Bearer s-1")] {
                let headers: Vec<(&str, &str)> = [("origin", "https://evil.example"), ("content-type", "text/plain")].into_iter().chain(bearer.map(|bearer| ("authorization", bearer))).collect();
                for (http2, body) in [(false, &framed), (true, &framed), (true, &long)] {
                    let (status, said_as, said, in_trailers) = posted(&shard, http2, path, &headers, body.clone()).await;
                    assert_eq!((status, said_as.as_str(), in_trailers), (StatusCode::UNSUPPORTED_MEDIA_TYPE, "text/plain", None), "{bearer:?} {http2} {}", body.len());
                    assert!(String::from_utf8_lossy(&said).contains("send application/grpc"), "{bearer:?}: {said:?}");
                }
                // Over HTTP/1.1, as a browser sends a page's POST, a request that says its body will be that long, and none of the body yet.
                let (length, bearer) = (format!("content-length: {}", long.len()), bearer.map(|bearer| format!("authorization: {bearer}")));
                let lines: Vec<&str> = ["origin: https://evil.example", "content-type: text/plain", length.as_str()].into_iter().chain(bearer.as_deref()).collect();
                let (head, said) = answer_to(&shard, &format!("POST {path}"), &lines).await;
                assert!(head.starts_with("http/1.1 415 ") && !head.contains("www-authenticate") && said.contains("send application/grpc"), "{bearer:?}: {head} {said}");
            }
            shard.seal_now().await;
        });
        // Each was counted as refused, and no row of any was taken.
        assert_eq!((metrics.records_in.load(Relaxed), metrics.rejected.load(Relaxed)), (2, 14));
        drop(rt);
        drop(shard);
        tables.unwrap().shutdown().unwrap();
        engine.shutdown().unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn over_the_wire_a_server_started_to_be_looked_into_has_its_allocator_give_back_for_a_post_that_bears_no_origin() {
        let (_metrics, engine, _tables, shard) = begun(&["--sink", "null", "--no-wal"]);
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let asked = |first: &str, lines: &[&str]| rt.block_on(answer_to(&shard, first, lines));
        {
            // A server that was not started to be looked into has no such address, whoever asks and however.
            let _not_looked_into = crate::heap::alone_with_counting(false);
            let (head, said) = asked("POST /heap/collect", &["content-length: 0"]);
            assert!(head.starts_with("http/1.1 404 ") && said == "not found", "{head} {said}");
        }
        {
            // One that was: for as long as this test may have the allocator asked, no other test asks it or reads what it counts.
            let _looked_into = crate::heap::alone_with_counting(true);
            // As a person asks it by hand: the allocator is asked, and the answer says what it held and what it gave back.
            let (head, said) = asked("POST /heap/collect", &["content-length: 0"]);
            assert!(head.starts_with("http/1.1 200 ") && said.starts_with("the allocator held ") && said.contains(" it gave back "), "{head} {said}");
            // Not by GET, which a browser makes of any address a page names; not by a page's POST, which bears the page's origin, whatever
            // that says; and what a browser asks ahead is answered as at any address. Each is a request for no address of the server's.
            let not_so: [(&str, &[&str]); 4] = [
                ("GET /heap/collect", &[]),
                ("POST /heap/collect", &["content-length: 0", "origin: https://evil.example", "content-type: text/plain"]),
                ("POST /heap/collect", &["content-length: 0", "origin: null"]),
                ("OPTIONS /heap/collect", &["origin: https://evil.example", "access-control-request-method: POST"]),
            ];
            for (first, lines) in not_so {
                let (head, said) = asked(first, lines);
                assert!(head.starts_with("http/1.1 404 ") && !head.contains("access-control-") && said == "not found", "{first} {lines:?}: {head} {said}");
            }
        }
        drop(rt);
        drop(shard);
        engine.shutdown().unwrap();
    }

    /// A server of one connection on a port of its own. It answers every
    /// request after `think` and asks its sender to end the connection at
    /// `age`. Gives its address, what tells it that the server is leaving,
    /// and the task, which says whether it was age that ended the connection.
    async fn one_connection(age: Option<Duration>, think: Duration) -> (SocketAddr, watch::Sender<bool>, tokio::task::JoinHandle<bool>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (leave, leaving) = watch::channel(false);
        let task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let server = auto::Builder::new(TokioExecutor::new());
            let answer = move |_req: Request<Incoming>| async move {
                tokio::time::sleep(think).await;
                Ok::<_, Infallible>(text(StatusCode::OK, "ok"))
            };
            serve_one(&server, stream, answer, age, leaving).await
        });
        (addr, leave, task)
    }

    async fn http1(addr: SocketAddr) -> hyper::client::conn::http1::SendRequest<Empty<Bytes>> {
        let stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        let (sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream)).await.unwrap();
        tokio::spawn(conn);
        sender
    }

    async fn http2(addr: SocketAddr) -> hyper::client::conn::http2::SendRequest<Empty<Bytes>> {
        let stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        let (sender, conn) = hyper::client::conn::http2::Builder::new(TokioExecutor::new()).handshake(TokioIo::new(stream)).await.unwrap();
        tokio::spawn(conn);
        sender
    }

    fn get(addr: SocketAddr) -> Request<Empty<Bytes>> {
        Request::get(format!("http://{addr}/")).header("host", addr.to_string()).body(Empty::new()).unwrap()
    }

    /// The memory a server's requests may hold before one waits is what it
    /// was where an eighth of the memory is as much, an eighth of the
    /// memory where it is less, never under a segment a thread, and what
    /// it is told.
    /// A server that was told to stop says what it still waits for, a while
    /// in and every so often after that, and nothing once it has stopped.
    #[test]
    fn a_stop_that_takes_long_says_what_it_waits_for() {
        let metrics = Arc::new(Metrics::default());
        metrics.upload_retries.store(7, Relaxed);
        assert_eq!(waits_for(&metrics, true, 7), "the requests under way to be answered");
        assert_eq!(waits_for(&metrics, false, 7), "the last writes to the tables");
        let (heard, said) = std::sync::mpsc::channel();
        let says = StopSays::begin(metrics.clone(), Duration::from_millis(50), Duration::from_millis(50), move |line| heard.send(line).unwrap());
        assert_eq!(said.recv_timeout(Duration::from_secs(10)).unwrap(), "stopping for 0 s: waits for the requests under way to be answered");
        metrics.queue_depth.store(1, Relaxed);
        metrics.uploads_in_flight.store(3, Relaxed);
        metrics.upload_retries.store(12, Relaxed);
        metrics.uncommitted_batches.store(2, Relaxed);
        metrics.merges_in_flight.store(1, Relaxed);
        says.answered();
        let last = "1 segment of requests to be written, 3 files on their way to the store (which failed 5 tries since: a file the store refuses is tried until it is taken, and the log, where there is one, has its rows), 2 batches of rows to be committed, 1 merge under way or waiting for its place";
        let until = Instant::now() + Duration::from_secs(10);
        while !said.recv_timeout(Duration::from_secs(10)).unwrap().ends_with(&format!("waits for {last}")) {
            assert!(Instant::now() < until);
        }
        drop(says);
        // It has ended, and with it what it said by.
        while said.recv().is_ok() {}
    }

    #[test]
    fn the_requests_held_follow_the_memory_only_where_it_is_small() {
        // Sixteen threads and workers, segments of 32 MiB: 1,536 MiB on a
        // machine of 16 GiB or more, as it was whatever the memory.
        for gib in [16u64, 32, 48, 61, 512] {
            assert_eq!(requests_budget_mib(16, 16, 32, 0, gib << 30), 1536, "{gib} GiB");
        }
        assert_eq!(requests_budget_mib(16, 16, 32, 0, 0), 1536);
        // An eighth of a container of 8 GiB, and a segment for each thread
        // however little there is.
        assert_eq!(requests_budget_mib(16, 16, 32, 0, 8 << 30), 1024);
        assert_eq!(requests_budget_mib(16, 16, 32, 0, 2 << 30), 512);
        // Four threads and workers want 384 MiB, which 8 GiB has.
        assert_eq!(requests_budget_mib(4, 4, 32, 0, 8 << 30), 384);
        // What an operator told is what it is.
        assert_eq!(requests_budget_mib(16, 16, 32, 100, 8 << 30), 3200);
        assert_eq!(requests_budget_mib(16, 16, 32, 4, 8 << 30), 512);
        assert_eq!(
            memory_line(8 << 30, true, 6144, Some(1024), 1024),
            "memory: the process may use 8192 MiB (its control group's limit); batches end sooner where 6144 MiB are held (--ingest-memory-mb); up to 1024 MiB of committed files are kept for the merges (--merge-keep-mb), and requests wait when 1024 MiB of them are held (--max-segments)"
        );
        assert!(memory_line(61 << 30, false, 46848, Some(4096), 1536).starts_with("memory: the process may use 62464 MiB (the machine's); batches end sooner where 46848 MiB are held (--ingest-memory-mb); up to 4096 MiB"));
        assert!(memory_line(0, false, 0, Some(4096), 1536).starts_with("memory: what the process may use could not be read; nothing holds its parts to it together (--ingest-memory-mb); up to 4096 MiB"));
        // A server that merges nothing keeps no file whatever the flag
        // says, and one told to keep none says so.
        assert_eq!(
            memory_line(8 << 30, true, 1000, None, 384),
            "memory: the process may use 8192 MiB (its control group's limit); batches end sooner where 1000 MiB are held (--ingest-memory-mb); no files are kept for merges, since this server merges none, and requests wait when 384 MiB of them are held (--max-segments)"
        );
        assert!(memory_line(8 << 30, true, 1000, Some(0), 384).contains("; no files are kept for the merges (--merge-keep-mb), and requests wait"));
        // A server of the tables that requests name has none of its own, and
        // merges those.
        use clap::Parser;
        let kept = |flags: &[&str], own| kept_for_merges(&Asked::parse_from(["serve", "--merge-keep-mb", "7"].iter().chain(flags).copied()).serve, own);
        assert_eq!([kept(&[], true), kept(&[], false)], [Some(7), None]);
        assert_eq!([kept(&["--tables-root", "file:///tmp/t"], false), kept(&["--tables-root", "file:///tmp/t", "--merge=false"], false)], [Some(7), None]);
    }

    /// A server bounds the stored bytes a merged file has sources of as
    /// `--merge-max-file-gib` says: 128 GiB unless told, and none at 0.
    #[test]
    fn a_server_bounds_a_merged_files_bytes_as_its_flag_says() {
        use clap::Parser;
        let policy = |flags: &[&str]| Asked::parse_from(["serve"].iter().chain(flags).copied()).serve.engine.merge_policy();
        assert_eq!(policy(&[]).max_file_bytes, 128 << 30);
        assert_eq!(policy(&["--merge-max-file-gib", "0.5"]).max_file_bytes, 1 << 29);
        assert_eq!(policy(&["--merge-max-file-gib", "0"]).max_file_bytes, 0);
    }

    #[derive(clap::Parser)]
    struct Asked {
        #[command(flatten)]
        serve: ServeArgs,
    }

    /// A server as `flags` say, with one ingest thread, up to where it
    /// would take connections.
    fn begun(flags: &[&str]) -> (Arc<Metrics>, Engine, Option<Arc<Tables>>, Arc<Shard>) {
        use clap::Parser;
        // These tests send the same bytes over and over and mean each to be
        // taken: nothing is remembered but where a test says for how long.
        let remember: &[&str] = if flags.contains(&"--remember-requests") { &[] } else { &["--remember-requests", "0"] };
        let asked = Asked::parse_from(["serve", "--ingest-threads", "1", "--workers", "2", "--max-batch-age-secs", "0.1", "--commit-interval-secs", "0.1"].iter().chain(remember).chain(flags));
        let metrics = Arc::new(Metrics::default());
        let (engine, tables, mut shards) = begin(&asked.serve, &metrics).unwrap();
        (metrics, engine, tables, shards.remove(0))
    }

    /// An export request of `rows` log records.
    fn logs(rows: usize) -> Bytes {
        use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
        use opentelemetry_proto::tonic::common::v1::{any_value, AnyValue};
        use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
        use prost::Message;
        let record = |n: usize| LogRecord {
            time_unix_nano: 1_700_000_000_000_000_000 + n as u64,
            body: Some(AnyValue { value: Some(any_value::Value::StringValue(format!("row {n}"))) }),
            ..Default::default()
        };
        let scope = ScopeLogs { log_records: (0..rows).map(record).collect(), ..Default::default() };
        let request = ExportLogsServiceRequest { resource_logs: vec![ResourceLogs { scope_logs: vec![scope], ..Default::default() }] };
        Bytes::from(request.encode_to_vec())
    }

    /// What the shard answers to requests, each of so many rows and for the
    /// table its header names, if it has one. What the shard holds at the
    /// end goes to the workers.
    fn give(shard: &Arc<Shard>, requests: &[(Option<&str>, usize)]) -> Vec<Result<(), StatusCode>> {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async {
            let mut answers = Vec::new();
            for (named, rows) in requests {
                let header = named.map(|name| HeaderValue::from_str(name).unwrap());
                let body = logs(*rows);
                let answer = tokio::time::timeout(Duration::from_secs(30), take(shard, Addressed::logs(header.as_ref()), body.clone(), Encoding::Identity, body)).await.expect("an answer");
                answers.push(answer.map(|_| ()).map_err(|Refusal(status, _)| status));
            }
            shard.seal_now().await;
            answers
        })
    }

    /// An export request of `rows` spans.
    fn spans(rows: usize) -> Bytes {
        use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
        use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span};
        use prost::Message;
        let span = |n: usize| Span {
            trace_id: vec![7; 16],
            span_id: (n as u64 + 1).to_be_bytes().to_vec(),
            name: format!("span {n}"),
            start_time_unix_nano: 1_700_000_000_000_000_000 + n as u64,
            end_time_unix_nano: 1_700_000_000_000_001_000 + n as u64,
            ..Default::default()
        };
        let scope = ScopeSpans { spans: (0..rows).map(span).collect(), ..Default::default() };
        let request = ExportTraceServiceRequest { resource_spans: vec![ResourceSpans { scope_spans: vec![scope], ..Default::default() }] };
        Bytes::from(request.encode_to_vec())
    }

    /// An export request of `rows` data points of one gauge.
    fn points(rows: usize) -> Bytes {
        use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
        use opentelemetry_proto::tonic::metrics::v1::{metric, number_data_point, Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics};
        use prost::Message;
        let point = |n: usize| NumberDataPoint { time_unix_nano: 1_700_000_000_000_000_000 + n as u64, value: Some(number_data_point::Value::AsDouble(n as f64)), ..Default::default() };
        let gauge = Metric { name: "queue.depth".into(), data: Some(metric::Data::Gauge(Gauge { data_points: (0..rows).map(point).collect() })), ..Default::default() };
        let scope = ScopeMetrics { metrics: vec![gauge], ..Default::default() };
        let request = ExportMetricsServiceRequest { resource_metrics: vec![ResourceMetrics { scope_metrics: vec![scope], ..Default::default() }] };
        Bytes::from(request.encode_to_vec())
    }

    /// What the shard answers to one request of a kind of telemetry, for
    /// the table or the workspace named.
    fn send(rt: &tokio::runtime::Runtime, shard: &Arc<Shard>, signal: Signal, table: Option<&str>, workspace: Option<&str>, body: Bytes) -> Result<(), StatusCode> {
        let header = |value: &str| HeaderValue::from_str(value).unwrap();
        let (table, workspace) = (table.map(header), workspace.map(header));
        let to = Addressed { signal, table: table.as_ref(), workspace: workspace.as_ref(), untold: None, key: None };
        let answer = rt.block_on(async { tokio::time::timeout(Duration::from_secs(30), take(shard, to, body.clone(), Encoding::Identity, body)).await.expect("an answer") });
        answer.map(|_| ()).map_err(|Refusal(status, _)| status)
    }

    /// What the table at `dir` was made as.
    fn made_at(dir: &std::path::Path) -> crate::iceberg::MadeAs {
        let store = crate::sink::Store::open(&SinkSpec::Local(dir.to_path_buf()), "us-west-2").unwrap().unwrap();
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(crate::iceberg::Table::made_as(&store)).unwrap().expect("a table")
    }

    /// The rows of the table at `dir`, read from what it has committed.
    fn rows_at(dir: &std::path::Path) -> Option<u64> {
        rows_of(dir, crate::batch::Shape::Otel)
    }

    /// The same for a table of `shape`.
    fn rows_of(dir: &std::path::Path, shape: crate::batch::Shape) -> Option<u64> {
        let store = crate::sink::Store::open(&SinkSpec::Local(dir.to_path_buf()), "us-west-2").unwrap().unwrap();
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(crate::iceberg::read_snapshot(&store, shape)).unwrap().map(|snapshot| snapshot.rows)
    }

    fn scratch(what: &str) -> PathBuf {
        std::env::temp_dir().join(format!("siglake-server-test-{what}-{}", uuid::Uuid::now_v7().simple()))
    }

    /// Wait until the passes a server makes by itself before it is ready
    /// are over ([`Tables::make_ready`]): each of them looks at the log's
    /// tables, the first too. A server of these tests has no catalog and
    /// starts on no table's log or on one it reads whole, so it is ready
    /// at its first pass. What a test puts into the log after that is
    /// looked at by the test alone, in the order the test makes.
    fn passes_over(tables: &Tables) {
        let began = Instant::now();
        while !tables.ready.load(Relaxed) {
            assert!(began.elapsed() < Duration::from_secs(60), "not ready");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn a_request_goes_to_the_table_its_header_names() {
        let dir = scratch("named");
        let (root, wal) = (format!("file://{}", dir.join("root").display()), dir.join("wal"));
        let (metrics, engine, tables, shard) = begun(&["--sink", "null", "--tables-root", &root, "--new-tables", "--wal-dir", wal.to_str().unwrap(), "--max-tables", "2"]);
        let answers = give(
            &shard,
            &[
                (Some("logs"), 3),
                (Some("acme.logs"), 7),
                // The namespace `default` given is the same table as none given.
                (Some("default.logs"), 2),
                // The server's own table is nowhere: a request that names
                // none is for the default workspace's table of its kind.
                (None, 1),
                (Some("Not-A-Name"), 1),
                (Some("a.b.c"), 1),
                // A third table is one more than the server may have
                // open: its sender is told to send again.
                (Some("other"), 1),
            ],
        );
        assert_eq!(answers, vec![Ok(()), Ok(()), Ok(()), Ok(()), Err(StatusCode::BAD_REQUEST), Err(StatusCode::BAD_REQUEST), Err(StatusCode::SERVICE_UNAVAILABLE)]);
        assert_eq!(metrics.records_in.load(Relaxed), 13);
        // And each log says which kind of telemetry is in it.
        assert_eq!(log_kind(&wal.join("tables/acme.logs")).unwrap(), Some(Signal::Logs));
        // Each table has a log of its own, under the server's.
        assert!(wal.join("tables/default.logs/shard-00").is_dir());
        assert!(wal.join("tables/acme.logs/shard-00").is_dir());
        drop(shard);
        tables.unwrap().shutdown().unwrap();
        engine.shutdown().unwrap();
        assert_eq!(rows_at(&dir.join("root/default/logs")), Some(6));
        assert_eq!(rows_at(&dir.join("root/acme/logs")), Some(7));
        assert!(!dir.join("root/default/other").exists());
        // What was committed is not left in the logs.
        let left = |table: &str| walkdir(&wal.join("tables").join(table)).into_iter().filter(|file| file.extension().is_some_and(|e| e == "wal")).count();
        assert_eq!((left("default.logs"), left("acme.logs")), (0, 0));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// Two servers given the same root, as two pods are, are each sent a
    /// request for a table neither has met, at the same moment: one of them
    /// makes the table and both write to it, and it holds the rows of both.
    #[test]
    fn two_servers_make_the_same_table_at_once() {
        let dir = scratch("two");
        let root = format!("file://{}", dir.join("root").display());
        let together = Arc::new(std::sync::Barrier::new(2));
        let server = |name: &'static str| {
            let (root, wal, together) = (root.clone(), dir.join(name), together.clone());
            std::thread::spawn(move || {
                let (metrics, engine, tables, shard) = begun(&["--sink", "null", "--tables-root", &root, "--new-tables", "--wal-dir", wal.to_str().unwrap(), "--writer", name]);
                together.wait();
                let answers = give(&shard, &[(Some("acme.logs"), 5), (Some("acme.more"), 3), (Some("acme.logs"), 2)]);
                drop(shard);
                tables.unwrap().shutdown().unwrap();
                engine.shutdown().unwrap();
                (answers, metrics.records_in.load(Relaxed))
            })
        };
        for served in [server("pod-a"), server("pod-b")] {
            let (answers, rows) = served.join().unwrap();
            assert_eq!(answers, vec![Ok(()), Ok(()), Ok(())]);
            assert_eq!(rows, 10);
        }
        assert_eq!(rows_at(&dir.join("root/acme/logs")), Some(14));
        assert_eq!(rows_at(&dir.join("root/acme/more")), Some(6));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// Waits until the server has closed `n` tables, and says how many it has.
    fn closed(metrics: &Metrics, n: u64) -> u64 {
        let began = Instant::now();
        while metrics.tables_closed.load(Relaxed) < n && began.elapsed() < Duration::from_secs(30) {
            std::thread::sleep(Duration::from_millis(10));
        }
        metrics.tables_closed.load(Relaxed)
    }

    #[derive(clap::Parser)]
    struct AskedToMake {
        #[command(flatten)]
        make: MakeTableArgs,
    }

    #[test]
    fn a_server_writes_the_tables_made_ahead_and_makes_none_unless_told_to() {
        use clap::Parser;
        let dir = scratch("ahead");
        let root = format!("file://{}", dir.join("root").display());
        // A program that ends waits for every name of the process that is put off, a test's among them that counts such waits.
        let one = crate::sink::one_at_a_time().blocking_lock();
        run_make_table(AskedToMake::parse_from(["make-table", "acme.logs", "--tables-root", &root]).make).unwrap();
        // Made once more, it is left as it is.
        run_make_table(AskedToMake::parse_from(["make-table", "acme.logs", "--tables-root", &root]).make).unwrap();
        drop(one);
        assert!(dir.join("root/acme/logs/metadata").is_dir());
        assert!(run_make_table(AskedToMake::parse_from(["make-table", "Acme.logs", "--tables-root", &root]).make).is_err());
        // One table open at most, so that a name that is no table's would
        // have a table to take the place of.
        let (metrics, engine, tables, shard) = begun(&["--sink", "null", "--no-wal", "--tables-root", &root, "--max-tables", "1", "--table-idle-secs", "0", "--table-evict-secs", "0"]);
        let answers = give(&shard, &[(Some("acme.logs"), 3), (Some("acme.lgos"), 2), (Some("other"), 1), (Some("acme.logs"), 4), (Some("acme.lgos"), 2)]);
        assert_eq!(answers, vec![Ok(()), Err(StatusCode::NOT_FOUND), Err(StatusCode::NOT_FOUND), Ok(()), Err(StatusCode::NOT_FOUND)]);
        // The table it writes gave way to none of them, and none was made.
        assert_eq!((metrics.tables_open.load(Relaxed), metrics.tables_closed.load(Relaxed)), (1, 0));
        assert_eq!(metrics.records_in.load(Relaxed), 7);
        drop(shard);
        tables.unwrap().shutdown().unwrap();
        engine.shutdown().unwrap();
        assert_eq!(rows_at(&dir.join("root/acme/logs")), Some(7));
        assert!(!dir.join("root/acme/lgos").exists() && !dir.join("root/default").exists());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[derive(clap::Parser)]
    struct AskedForAWorkspace {
        #[command(flatten)]
        make: MakeWorkspaceArgs,
    }

    #[derive(clap::Parser)]
    struct AskedToKeep {
        #[command(flatten)]
        keep: RetentionArgs,
    }

    /// What the hint of the table at `location` says.
    fn hint_at(location: &str) -> Option<u64> {
        let store = crate::sink::Store::open(&location.parse().unwrap(), "us-west-2").unwrap().unwrap();
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async {
            use object_store::ObjectStoreExt;
            let got = store.store.get(&store.key("metadata/version-hint.text")).await.ok()?;
            String::from_utf8_lossy(&got.bytes().await.ok()?).trim().parse().ok()
        })
    }

    /// `make-table` and `retention` are programs that commit and end. In
    /// a store where the names a commit writes again are put off, as in
    /// Google Cloud Storage, each has written them before it ends.
    #[test]
    fn make_table_and_retention_end_with_the_names_written() {
        use clap::Parser;
        let _one = crate::sink::one_at_a_time().blocking_lock();
        let root = format!("file://{}/made-{}", crate::sink::MEMORY_FOR_TESTS, std::process::id());
        let table = format!("{root}/acme/logs");
        let left = crate::sink::rewrites_counted().left;
        run_make_table(AskedToMake::parse_from(["make-table", "acme.logs", "--tables-root", &root]).make).unwrap();
        assert_eq!(hint_at(&table), Some(1));
        run_retention(AskedToKeep::parse_from(["retention", "acme.logs", "--tables-root", &root, "--retention-secs", "3600"]).keep).unwrap();
        assert_eq!(hint_at(&table), Some(2));
        run_retention(AskedToKeep::parse_from(["retention", "acme.logs", "--tables-root", &root, "--forever"]).keep).unwrap();
        assert_eq!(hint_at(&table), Some(3));
        assert_eq!(crate::sink::rewrites_counted().left, left);
    }

    /// A server's table that is closed has written the names its commits
    /// write again before its close is done: here those of its first
    /// version, closed at once, in a store that does not say what a name
    /// holds, for it to be written, before the close has come to wait
    /// for its writes. And the server's own figures say each count of
    /// what became of such writes as it is.
    #[test]
    fn a_table_that_is_closed_has_its_names_written_and_the_figures_count_them() {
        let _one = crate::sink::one_at_a_time().blocking_lock();
        let sink = format!("file://{}/held-closed-{}", crate::sink::MEMORY_FOR_TESTS, std::process::id());
        let before = crate::sink::rewrites_counted();
        let (metrics, engine, _tables, shard) = begun(&["--sink", &sink, "--no-wal"]);
        drop(shard);
        engine.shutdown().unwrap();
        assert_eq!(hint_at(&sink), Some(1));
        let closed = crate::sink::rewrites_counted();
        assert!(closed.put_off > before.put_off);
        assert_eq!((closed.left, closed.given_up), (before.left, before.given_up));
        // Each count raised by an amount of its own: the figures say each as it is.
        let seven = |counted: &crate::sink::RewriteCounts| [counted.put_off, counted.sent_again, counted.refused_for_anothers, counted.refused_for_too_many, counted.late, counted.given_up, counted.left];
        crate::sink::count_more([1, 2, 3, 4, 5, 6, 7]);
        let (counted, figures) = (seven(&crate::sink::rewrites_counted()), metrics.snapshot());
        let said = [figures.rewrites_put_off, figures.rewrites_sent_again, figures.rewrites_refused_for_anothers, figures.rewrites_refused_for_too_many, figures.rewrites_late, figures.rewrites_given_up, figures.rewrites_left];
        assert_eq!(said, counted);
        assert_eq!(std::array::from_fn::<u64, 7, _>(|n| counted[n] - seven(&closed)[n]), [1, 2, 3, 4, 5, 6, 7]);
        let text = crate::metrics::prometheus(&figures);
        for (name, count) in ["put_off", "sent_again", "refused_for_anothers", "refused_for_too_many", "late", "given_up", "left"].into_iter().zip(counted) {
            assert!(text.contains(&format!("siglake_rewrites_{name} {count}\n")), "{name}");
        }
    }

    #[test]
    fn one_server_takes_logs_spans_and_points_each_to_a_table_of_its_kind() {
        use crate::batch::Shape;
        use clap::Parser;
        let dir = scratch("kinds");
        let root = format!("file://{}", dir.join("root").display());
        let one = crate::sink::one_at_a_time().blocking_lock();
        run_make_workspace(AskedForAWorkspace::parse_from(["make-workspace", "acme", "--tables-root", &root]).make).unwrap();
        // A table of spans under a name of its own, with a list of indexes of its own.
        let own = "time-buckets,group-counts,seg3,fields,minutes,keys";
        run_make_table(AskedToMake::parse_from(["make-table", "acme.checkout_spans", "--tables-root", &root, "--shape", "traces", "--index", own]).make).unwrap();
        drop(one);
        let (metrics, engine, tables, shard) = begun(&["--sink", "null", "--no-wal", "--tables-root", &root]);
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let send = |signal, table, workspace, body| send(&rt, &shard, signal, table, workspace, body);
        // One header for all three kinds: the endpoint says which table.
        assert_eq!(send(Signal::Logs, None, Some("acme"), logs(5)), Ok(()));
        assert_eq!(send(Signal::Traces, None, Some("acme"), spans(4)), Ok(()));
        assert_eq!(send(Signal::Metrics, None, Some("acme"), points(3)), Ok(()));
        assert_eq!(send(Signal::Traces, Some("acme.checkout_spans"), None, spans(2)), Ok(()));
        // A table of logs of its own is sent a record whose body is not
        // UTF-8: the door takes it, since its framing is right.
        let one = crate::sink::one_at_a_time().blocking_lock();
        run_make_table(AskedToMake::parse_from(["make-table", "acme.batch_logs", "--tables-root", &root]).make).unwrap();
        drop(one);
        let mut malformed = Vec::new();
        for field in [1, 5, 2, 2, 1] {
            // A string of three bytes that are no text, as a body, in a record, a scope's and a resource's.
            let inner = if malformed.is_empty() { vec![0xff, 0xfe, b'a'] } else { std::mem::take(&mut malformed) };
            crate::pb::put_bytes(&mut malformed, field, &inner);
        }
        assert_eq!(send(Signal::Logs, Some("acme.batch_logs"), None, Bytes::from(malformed)), Ok(()));
        // A table takes its own kind alone, whichever name it is asked for by.
        assert_eq!(send(Signal::Logs, Some("acme.traces"), None, logs(1)), Err(StatusCode::BAD_REQUEST));
        assert_eq!(send(Signal::Metrics, Some("acme.checkout_spans"), None, points(1)), Err(StatusCode::BAD_REQUEST));
        // Neither named: the default workspace, which nobody made. And a name that is none.
        assert_eq!(send(Signal::Logs, None, None, logs(1)), Err(StatusCode::NOT_FOUND));
        assert_eq!(send(Signal::Logs, None, Some("Acme"), logs(1)), Err(StatusCode::BAD_REQUEST));
        rt.block_on(shard.seal_now());
        assert_eq!(metrics.records_in.load(Relaxed), 15);
        // What was mended is counted where the record is decoded, which is
        // after the answer.
        let from = Instant::now();
        while metrics.repaired_text.load(Relaxed) == 0 && from.elapsed() < Duration::from_secs(20) {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!((metrics.repaired_text.load(Relaxed), metrics.repaired_cut.load(Relaxed), metrics.repaired_ids.load(Relaxed)), (1, 0, 0));
        // Each table's own counters beside the server's sums: what it took,
        // and nothing of what was refused; and what was mended inside its
        // records, for the table that was sent them and no other.
        let mut text = String::new();
        taken_text(&tables.as_ref().unwrap().taken.lock().unwrap(), &mut text);
        for (table, counter, value) in [
            ("logs", "records_in", 5),
            ("traces", "records_in", 4),
            ("metrics", "records_in", 3),
            ("checkout_spans", "records_in", 2),
            ("traces", "requests", 1),
            ("logs", "requests", 1),
            ("batch_logs", "records_in", 1),
            ("batch_logs", "repaired_text", 1),
            ("batch_logs", "repaired_cut", 0),
            ("batch_logs", "repaired_ids", 0),
            ("logs", "repaired_text", 0),
            ("traces", "repaired_ids", 0),
        ] {
            let line = format!("siglake_table_{counter}{{workspace=\"acme\",table=\"{table}\"}} {value}");
            assert!(text.lines().any(|l| l == line), "{line} is not in\n{text}");
        }
        assert_eq!(text.lines().count(), 35);
        drop(shard);
        tables.unwrap().shutdown().unwrap();
        engine.shutdown().unwrap();
        let at = |table: &str| dir.join("root/acme").join(table);
        assert_eq!(rows_of(&at("logs"), Shape::Otel), Some(5));
        assert_eq!(rows_of(&at("traces"), Shape::Traces), Some(4));
        assert_eq!(rows_of(&at("metrics"), Shape::Metrics), Some(3));
        assert_eq!(rows_of(&at("checkout_spans"), Shape::Traces), Some(2));
        // Each is as it was made: its kind, and the indexes its files hold.
        assert_eq!(made_at(&at("checkout_spans")).index, Some(crate::index::IndexSet::asked(own).unwrap()));
        assert_eq!((made_at(&at("logs")).shape, made_at(&at("traces")).shape, made_at(&at("metrics")).shape), (Shape::Otel, Shape::Traces, Shape::Metrics));
        assert!(made_at(&at("metrics")).index.unwrap().record_attributes && !made_at(&at("logs")).index.unwrap().record_attributes);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn with_tokens_a_request_is_taken_for_the_workspaces_its_token_may_send_to() {
        let dir = scratch("tokens");
        std::fs::create_dir_all(&dir).unwrap();
        let (root, file) = (format!("file://{}", dir.join("root").display()), dir.join("tokens.json"));
        std::fs::write(&file, r#"{"tokens": [{"name": "acme", "token": "a-1", "send": ["acme"]}, {"name": "first", "token": "d-1", "send": ["default"], "ask": ["acme"]}]}"#).unwrap();
        let (_metrics, engine, tables, shard) = begun(&["--sink", "null", "--no-wal", "--tables-root", &root, "--tokens", file.to_str().unwrap()]);
        let may = |token: Option<&str>, table: Option<&str>, workspace: Option<&str>| {
            let header = |value: &str| HeaderValue::from_str(value).unwrap();
            let named = Named { table: table.map(header), workspace: workspace.map(header), key: None };
            let bearer = token.map(|token| header(&format!("Bearer {token}")));
            allowed(&shard, bearer.as_ref(), &named, Signal::Logs).map_err(|Refusal(status, _)| status)
        };
        assert_eq!(may(Some("a-1"), None, Some("acme")), Ok(()));
        assert_eq!(may(Some("a-1"), Some("acme.checkout_spans"), None), Ok(()));
        // The table named is where the rows go, whatever workspace is named beside it.
        assert_eq!(may(Some("a-1"), Some("other.logs"), Some("acme")), Err(StatusCode::FORBIDDEN));
        assert_eq!(may(Some("a-1"), None, Some("other")), Err(StatusCode::FORBIDDEN));
        // Neither named, or a table with no namespace: the default workspace.
        assert_eq!(may(Some("a-1"), None, None), Err(StatusCode::FORBIDDEN));
        assert_eq!(may(Some("a-1"), Some("logs"), None), Err(StatusCode::FORBIDDEN));
        assert_eq!((may(Some("d-1"), None, None), may(Some("d-1"), Some("logs"), None)), (Ok(()), Ok(())));
        // A token that may ask of a workspace may not send to it for that.
        assert_eq!(may(Some("d-1"), None, Some("acme")), Err(StatusCode::FORBIDDEN));
        assert_eq!((may(None, None, Some("acme")), may(Some("nobody's"), None, Some("acme"))), (Err(StatusCode::UNAUTHORIZED), Err(StatusCode::UNAUTHORIZED)));
        drop(shard);
        tables.unwrap().shutdown().unwrap();
        engine.shutdown().unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn with_tokens_metrics_name_workspaces_and_tables_only_to_a_token_for_every_workspace() {
        let dir = scratch("metrics-tokens");
        std::fs::create_dir_all(&dir).unwrap();
        let (tokens, limits) = (dir.join("tokens.json"), dir.join("limits.json"));
        std::fs::write(
            &tokens,
            r#"{"tokens": [{"name": "acme", "token": "a-1", "send": ["acme"], "ask": ["acme"]}, {"name": "senders", "token": "s-1", "send": ["*"]}, {"name": "operators", "token": "o-1", "send": ["*"], "ask": ["*"]}]}"#,
        )
        .unwrap();
        std::fs::write(&limits, r#"{"workspaces": {"acme": {"rows_per_second": 100}}}"#).unwrap();
        for with_tokens in [true, false] {
            let root = format!("file://{}", dir.join(if with_tokens { "with" } else { "without" }).display());
            let mut flags = vec!["--sink", "null", "--no-wal", "--tables-root", &root, "--new-tables", "--limits", limits.to_str().unwrap()];
            if with_tokens {
                flags.extend(["--tokens", tokens.to_str().unwrap()]);
            }
            let (_metrics, engine, tables, shard) = begun(&flags);
            // A thousand rows taken for acme.logs, ten seconds' worth of what acme may send, and a request refused after them.
            let mut headers = HeaderMap::new();
            headers.insert(TABLE_HEADER, HeaderValue::from_static("acme.logs"));
            let named = Named::of(&headers);
            assert!(may_send(&shard, &named, Signal::Logs).is_ok());
            let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            assert!(rt.block_on(take(&shard, named.addressed(Signal::Logs), logs(1000), Encoding::Identity, logs(1000))).is_ok());
            assert!(may_send(&shard, &named, Signal::Logs).is_err());
            let said = |token: Option<&str>| metrics_text(&shard, token.map(|token| format!("Bearer {token}")).as_deref().map(str::as_bytes));
            let names = |text: &str| text.contains("siglake_table_records_in{workspace=\"acme\",table=\"logs\"} 1000\n") && text.contains("siglake_workspace_refused_limit{workspace=\"acme\"} 1\n");
            // The token whoever runs the server has: all of it, and no word of anything left out.
            let whole = said(Some("o-1"));
            assert!(names(&whole) && !whole.contains("left out"), "{whole}");
            let others = [None, Some("a-1"), Some("s-1"), Some("nobody's")];
            for token in others {
                let text = said(token);
                if !with_tokens {
                    // A server without tokens says all of it to anyone.
                    assert!(names(&text) && !text.contains("left out"), "{token:?}: {text}");
                    continue;
                }
                // No token, one for a workspace, one that may send to all and ask of none, one the file does not have:
                // nothing that names a workspace or a table, and one line that says so.
                assert!(!text.contains("acme") && !text.contains("workspace=") && !text.contains("table="), "{token:?}: {text}");
                let (comments, series): (Vec<&str>, Vec<&str>) = text.lines().partition(|line| line.starts_with('#'));
                assert!(!series.iter().any(|line| line.starts_with("siglake_table_") || line.starts_with("siglake_workspace_")), "{token:?}: {text}");
                assert_eq!(comments.iter().filter(|line| line.contains("left out")).count(), 1, "{token:?}: {text}");
                // The server's own sums are there, as they are for anyone.
                assert!(series.iter().any(|line| line.starts_with("siglake_records_in ")) && series.iter().any(|line| line.starts_with("siglake_requests_remembered ")) == whole.contains("siglake_requests_remembered "), "{token:?}: {text}");
            }
            drop(shard);
            tables.unwrap().shutdown().unwrap();
            engine.shutdown().unwrap();
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_table_made_by_its_first_request_is_of_the_kind_its_endpoint_takes() {
        use crate::batch::Shape;
        let dir = scratch("kinds-new");
        let root = format!("file://{}", dir.join("root").display());
        let (metrics, engine, tables, shard) = begun(&["--sink", "null", "--no-wal", "--tables-root", &root, "--new-tables"]);
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let send = |signal, table, workspace, body| send(&rt, &shard, signal, table, workspace, body);
        assert_eq!(send(Signal::Metrics, None, None, points(6)), Ok(()));
        assert_eq!(send(Signal::Traces, None, Some("shop"), spans(2)), Ok(()));
        assert_eq!(send(Signal::Logs, None, Some("shop"), logs(3)), Ok(()));
        // The table made for spans takes no log records afterwards.
        assert_eq!(send(Signal::Logs, Some("shop.traces"), None, logs(1)), Err(StatusCode::BAD_REQUEST));
        rt.block_on(shard.seal_now());
        assert_eq!(metrics.records_in.load(Relaxed), 11);
        drop(shard);
        tables.unwrap().shutdown().unwrap();
        engine.shutdown().unwrap();
        assert_eq!(rows_of(&dir.join("root/default/metrics"), Shape::Metrics), Some(6));
        assert_eq!(rows_of(&dir.join("root/shop/traces"), Shape::Traces), Some(2));
        assert_eq!(rows_of(&dir.join("root/shop/logs"), Shape::Otel), Some(3));
        // Each with the indexes a table of its kind has by default.
        assert!(made_at(&dir.join("root/default/metrics")).index.unwrap().record_attributes);
        assert_eq!(made_at(&dir.join("root/shop/traces")).index, made_at(&dir.join("root/shop/logs")).index);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn attribute_values_are_in_the_index_by_default_as_the_shape_of_the_table_asks() {
        use clap::Parser;
        let of = |more: &[&str]| {
            let mut words = vec!["make-table", "acme.t", "--tables-root", "file:///nowhere"];
            words.extend_from_slice(more);
            AskedToMake::parse_from(words).make.engine.index_set()
        };
        // Logs and spans: the resource's and the scope's. Data points: every attribute's.
        let (logs, spans, points) = (of(&[]), of(&["--shape", "traces"]), of(&["--shape", "metrics"]));
        assert!(logs.attributes && !logs.record_attributes);
        assert!(spans.attributes && !spans.record_attributes);
        assert!(points.attributes && points.record_attributes);
        // A list that is given is the whole of what is built.
        let plain = of(&["--index", crate::engine::DEFAULT_INDEX]);
        assert!(!plain.attributes && plain.seg3 && plain.keys);
        assert_eq!(of(&["--index", "time-buckets,group-counts,seg3,positions,fields,minutes,keys,resource-attributes"]).to_string(), logs.to_string());
    }

    #[test]
    fn a_table_no_request_names_is_closed_and_opened_again_when_one_does() {
        let dir = scratch("idle");
        let (root, wal) = (format!("file://{}", dir.join("root").display()), dir.join("wal"));
        let (metrics, engine, tables, shard) = begun(&["--sink", "null", "--tables-root", &root, "--new-tables", "--wal-dir", wal.to_str().unwrap(), "--table-idle-secs", "0.3"]);
        assert_eq!(give(&shard, &[(Some("acme.logs"), 5), (Some("acme.more"), 2)]), vec![Ok(()), Ok(())]);
        assert_eq!(metrics.tables_open.load(Relaxed), 2);
        // No request for either: both are closed, with their rows in them
        // and nothing left in their logs.
        assert_eq!(closed(&metrics, 2), 2);
        assert_eq!(metrics.tables_open.load(Relaxed), 0);
        assert_eq!(rows_at(&dir.join("root/acme/logs")), Some(5));
        assert_eq!(rows_at(&dir.join("root/acme/more")), Some(2));
        assert!(!walkdir(&wal.join("tables")).iter().any(|file| file.extension().is_some_and(|e| e == "wal")));
        // A request names one of them again: it is opened, and takes the rows.
        assert_eq!(give(&shard, &[(Some("acme.logs"), 3)]), vec![Ok(())]);
        assert_eq!(metrics.tables_open.load(Relaxed), 1);
        drop(shard);
        tables.unwrap().shutdown().unwrap();
        engine.shutdown().unwrap();
        assert_eq!(rows_at(&dir.join("root/acme/logs")), Some(8));
        assert_eq!(rows_at(&dir.join("root/acme/more")), Some(2));
        assert_eq!(metrics.records_in.load(Relaxed), 10);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn what_json_says_is_kept_in_the_log_compressed_and_counted_as_it_arrived() {
        let dir = scratch("json-log");
        let (root, wal) = (format!("file://{}", dir.join("root").display()), dir.join("wal"));
        let (metrics, engine, tables, shard) = begun(&["--sink", "null", "--tables-root", &root, "--new-tables", "--wal-dir", wal.to_str().unwrap()]);
        assert!(shard.logged);
        // What a request of JSON said, as the protobuf the server made of it.
        let payload = logs(2000);
        let (wire, kept) = for_the_log(&shard, &payload);
        assert_eq!(kept, Encoding::Zstd);
        assert!(wire.len() * 3 < payload.len(), "{} of {}", wire.len(), payload.len());
        assert_eq!(crate::wire::inflate(kept, wire.clone(), payload.len()).unwrap(), payload);
        // Again by the same thread, which has its compressor by now.
        assert_eq!(for_the_log(&shard, &payload).0, wire);
        // Nothing is gained on a few bytes that do not compress: as they are.
        let few = Bytes::from_static(&[10, 0]);
        assert_eq!(for_the_log(&shard, &few), (few, Encoding::Identity));
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let header = HeaderValue::from_static("acme.logs");
        // It arrived as 777 bytes of JSON, say, and is counted by those.
        let taken = rt.block_on(take_arrived(&shard, Addressed::logs(Some(&header)), wire.clone(), kept, payload.clone(), 777));
        assert_eq!(taken.map_err(|Refusal(status, _)| status), Ok(Took::Now));
        assert_eq!((metrics.wire_bytes_in.load(Relaxed), metrics.bytes_in.load(Relaxed), metrics.records_in.load(Relaxed)), (777, payload.len() as u64, 2000));
        // The log was written what was compressed, and nothing the size of the protobuf.
        assert_eq!(metrics.wal_bytes.load(Relaxed), (crate::wal::FRAME_HEADER + wire.len()) as u64);
        rt.block_on(shard.seal_now());
        drop(shard);
        tables.unwrap().shutdown().unwrap();
        engine.shutdown().unwrap();
        assert_eq!(rows_at(&dir.join("root/acme/logs")), Some(2000));
        // A server that keeps no log has nothing to compress for.
        let (_, engine, _, bare) = begun(&["--sink", "null", "--no-wal"]);
        assert!(!bare.logged);
        assert_eq!(for_the_log(&bare, &payload), (payload.clone(), Encoding::Identity));
        drop(bare);
        engine.shutdown().unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn protobuf_sent_plain_is_compressed_for_the_log_and_what_its_sender_compressed_is_kept() {
        let dir = scratch("plain-log");
        let (root, wal) = (format!("file://{}", dir.join("root").display()), dir.join("wal"));
        let (metrics, engine, tables, shard) = begun(&["--sink", "null", "--tables-root", &root, "--new-tables", "--wal-dir", wal.to_str().unwrap()]);
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let header = HeaderValue::from_static("acme.logs");
        let payload = logs(2000);
        // Sent plain: the log is written it compressed, and it is counted by the bytes that arrived.
        let (wire, kept) = for_the_log(&shard, &payload);
        assert_eq!(kept, Encoding::Zstd);
        let taken = rt.block_on(take_sent(&shard, Addressed::logs(Some(&header)), payload.clone(), Encoding::Identity, payload.clone()));
        assert_eq!(taken.map_err(|Refusal(status, _)| status), Ok(Took::Now));
        assert_eq!((metrics.wire_bytes_in.load(Relaxed), metrics.bytes_in.load(Relaxed)), (payload.len() as u64, payload.len() as u64));
        assert_eq!(metrics.wal_bytes.load(Relaxed), (crate::wal::FRAME_HEADER + wire.len()) as u64);
        // Compressed by its sender, with gzip here: the log is written what arrived.
        let sent = Bytes::from(crate::bench::compress(Encoding::Gzip, &payload).unwrap());
        assert!(sent.len() < payload.len());
        let before = metrics.wal_bytes.load(Relaxed);
        let taken = rt.block_on(take_sent(&shard, Addressed::logs(Some(&header)), sent.clone(), Encoding::Gzip, payload.clone()));
        assert_eq!(taken.map_err(|Refusal(status, _)| status), Ok(Took::Now));
        assert_eq!(metrics.wal_bytes.load(Relaxed) - before, (crate::wal::FRAME_HEADER + sent.len()) as u64);
        assert_eq!(metrics.wire_bytes_in.load(Relaxed), (payload.len() + sent.len()) as u64);
        rt.block_on(shard.seal_now());
        drop(shard);
        tables.unwrap().shutdown().unwrap();
        engine.shutdown().unwrap();
        assert_eq!(rows_at(&dir.join("root/acme/logs")), Some(4000));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn nothing_is_committed_before_the_log_holds_it() {
        use std::os::unix::fs::PermissionsExt;
        let dir = scratch("ahead");
        let (root, wal) = (format!("file://{}", dir.join("root").display()), dir.join("wal"));
        let flags = ["--sink", "null", "--tables-root", &root, "--new-tables", "--wal-dir", wal.to_str().unwrap(), "--remember-requests", "600"];
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let name = HeaderValue::from_static("acme.logs");
        let to = || Addressed { signal: Signal::Logs, table: Some(&name), workspace: None, untold: None, key: None };
        let until = |what: &dyn Fn() -> bool| {
            let began = Instant::now();
            while !what() && began.elapsed() < Duration::from_secs(10) {
                std::thread::sleep(Duration::from_millis(5));
            }
            what()
        };
        let (first, second) = (logs(3), logs(5));
        let (metrics, engine, tables, shard) = begun(&flags);
        // A request answered and committed: its table is made, and what it
        // is remembered by is kept beside the log.
        assert_eq!(rt.block_on(take_sent(&shard, to(), first.clone(), Encoding::Identity, first.clone())).map_err(|Refusal(status, _)| status), Ok(Took::Now));
        rt.block_on(shard.seal_now());
        assert!(until(&|| metrics.rows_committed.load(Relaxed) == 3));
        // The log's disk stalls: its writer is held where it stands. And
        // nothing more is kept beside the log, as on a disk that takes no
        // write: what a commit would keep there of its requests is not kept.
        let held = tables.as_ref().unwrap().wal_threads[0].hold();
        let seen = wal.join("tables/acme.logs/seen");
        let kept: Vec<PathBuf> = std::fs::read_dir(&seen).unwrap().map(|file| file.unwrap().path()).collect();
        let allow = |of_the_directory: u32, of_its_files: u32| {
            for file in &kept {
                std::fs::set_permissions(file, std::fs::Permissions::from_mode(of_its_files)).unwrap();
            }
            std::fs::set_permissions(&seen, std::fs::Permissions::from_mode(of_the_directory)).unwrap();
        };
        allow(0o555, 0o444);
        // A second request is taken meanwhile and is not answered: its
        // answer waits for its frame. Its segment goes to the workers, and
        // its rows to the store.
        rt.block_on(async {
            let _ = tokio::time::timeout(Duration::ZERO, take_sent(&shard, to(), second.clone(), Encoding::Identity, second.clone())).await;
            shard.seal_now().await;
        });
        // The commit of those rows waits for the frame: nothing of them is
        // in the table.
        assert!(until(&|| metrics.commits_waited_for_log.load(Relaxed) == 1));
        assert_eq!((metrics.commits.load(Relaxed), metrics.rows_committed.load(Relaxed)), (1, 3));
        // The server is killed as it stands, and its writer never comes to
        // the frame. (Nothing of it is dropped: that would let the writer
        // on, as a kill does not.)
        std::mem::forget((held, shard, tables, engine));
        allow(0o755, 0o644);
        // The server that starts finds the request neither in the table,
        // nor in the log, nor among those remembered. It takes it when its
        // sender sends it again, and the table has it once.
        let (metrics, engine, tables, shard) = begun(&flags);
        assert_eq!(rt.block_on(take_sent(&shard, to(), second.clone(), Encoding::Identity, second.clone())).map_err(|Refusal(status, _)| status), Ok(Took::Now));
        rt.block_on(shard.seal_now());
        drop(shard);
        tables.unwrap().shutdown().unwrap();
        engine.shutdown().unwrap();
        assert_eq!(metrics.records_in.load(Relaxed), 5);
        assert_eq!(rows_at(&dir.join("root/acme/logs")), Some(8));
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A request of more rows than a batch's columns hold is several files.
    /// A server that is killed with some of them stored and the others not
    /// has committed none of its rows and let go of none: the one that
    /// starts after it puts every row in the table once.
    #[test]
    fn a_server_killed_between_two_files_of_a_request_puts_each_of_its_rows_in_the_table_once() {
        use crate::batch::Shape::{Metrics, Otel, Traces};
        for (shape, signal, named) in [(Otel, Signal::Logs, "acme.logs"), (Traces, Signal::Traces, "acme.traces"), (Metrics, Signal::Metrics, "acme.metrics")] {
            let dir = scratch("between-files");
            let (root, wal) = (format!("file://{}", dir.join("root").display()), dir.join("wal"));
            let flags = ["--sink", "null", "--tables-root", &root, "--new-tables", "--wal-dir", wal.to_str().unwrap()];
            let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            let name = HeaderValue::from_static(named);
            let to = || Addressed { signal, table: Some(&name), workspace: None, untold: None, key: None };
            let address = format!("{root}/{}", named.replace('.', "/"));
            // Its batches hold a megabyte, and its worker stops with two
            // files handed over.
            crate::pipeline::STANDS_STILL_AFTER.lock().unwrap().push((address.clone(), 1 << 20, 2));
            let (metrics, engine, tables, shard) = begun(&flags);
            let request = |rows| crate::room::tests::request(shape, 10, rows, &[]);
            let requests = [request(7), crate::room::tests::long_rows(shape, 4_096, 1_000), request(5)].map(Bytes::from);
            rt.block_on(async {
                for request in &requests {
                    assert_eq!(take_sent(&shard, to(), request.clone(), Encoding::Identity, request.clone()).await.map_err(|Refusal(status, _)| status), Ok(Took::Now), "{shape}");
                }
                shard.seal_now().await;
            });
            let began = Instant::now();
            while metrics.files_uploaded.load(Relaxed) < 2 && began.elapsed() < Duration::from_secs(20) {
                std::thread::sleep(Duration::from_millis(5));
            }
            // Ten times what its commits wait for one another.
            std::thread::sleep(Duration::from_secs(1));
            assert_eq!((metrics.files_uploaded.load(Relaxed), metrics.commits.load(Relaxed), metrics.rows_committed.load(Relaxed)), (2, 0, 0), "{shape}");
            // Killed as it stands: nothing of it is dropped.
            std::mem::forget((shard, tables, engine));
            crate::pipeline::STANDS_STILL_AFTER.lock().unwrap().retain(|(table, ..)| *table != address);
            let (metrics, engine, tables, shard) = begun(&flags);
            drop(shard);
            tables.unwrap().shutdown().unwrap();
            engine.shutdown().unwrap();
            assert_eq!(metrics.rows_committed.load(Relaxed), 1_012, "{shape}");
            assert_eq!(rows_of(&dir.join("root").join(named.replace('.', "/")), shape), Some(1_012), "{shape}");
            std::fs::remove_dir_all(&dir).ok();
        }
    }

    #[test]
    fn a_segment_whose_requests_could_not_be_remembered_beside_the_log_stays_in_it_until_they_are() {
        let dir = scratch("unkept");
        let (root, wal) = (format!("file://{}", dir.join("root").display()), dir.join("wal"));
        let flags = ["--sink", "null", "--tables-root", &root, "--new-tables", "--wal-dir", wal.to_str().unwrap(), "--remember-requests", "600"];
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let name = HeaderValue::from_static("acme.logs");
        let to = || Addressed { signal: Signal::Logs, table: Some(&name), workspace: None, untold: None, key: None };
        let until = |what: &dyn Fn() -> bool| {
            let began = Instant::now();
            while !what() && began.elapsed() < Duration::from_secs(10) {
                std::thread::sleep(Duration::from_millis(5));
            }
            what()
        };
        let send = |shard: &Arc<Shard>, request: &Bytes| {
            rt.block_on(async {
                let took = take_sent(shard, to(), request.clone(), Encoding::Identity, request.clone()).await.map_err(|Refusal(status, _)| status);
                shard.seal_now().await;
                took
            })
        };
        let log = wal.join("tables/acme.logs");
        let (seen, aside) = (log.join("seen"), dir.join("seen-aside"));
        let segments = || walkdir(&log).iter().filter(|file| file.extension().is_some_and(|e| e == "wal")).count();
        let kept = || walkdir(&seen).iter().map(|file| std::fs::metadata(file).map_or(0, |file| file.len())).sum::<u64>() / 16;
        // Nothing can be kept beside the log, whoever runs this: where the
        // directory of what is kept would be there is a file.
        let no_keeping = || {
            std::fs::rename(&seen, &aside).unwrap();
            std::fs::write(&seen, b"").unwrap();
        };
        let keeping = || {
            std::fs::remove_file(&seen).unwrap();
            std::fs::rename(&aside, &seen).unwrap();
        };
        let requests = [logs(3), logs(5), logs(7), logs(2), logs(4)];
        let (metrics, engine, tables, shard) = begun(&flags);
        let committed = |rows: u64| until(&|| metrics.rows_committed.load(Relaxed) == rows);
        // A request committed where all is well: its segment is let go of,
        // and what it is remembered by is kept beside the log.
        assert_eq!(send(&shard, &requests[0]), Ok(Took::Now));
        assert!(committed(3) && until(&|| segments() == 0));
        assert_eq!(kept(), 1);
        // Two commits whose requests cannot be remembered there: their
        // segments stay in the log.
        no_keeping();
        assert_eq!(send(&shard, &requests[1]), Ok(Took::Now));
        assert!(committed(8));
        assert_eq!(segments(), 1);
        assert_eq!(send(&shard, &requests[2]), Ok(Took::Now));
        assert!(committed(15));
        assert_eq!(segments(), 2);
        // The first commit that can keeps what all three are remembered by,
        // and the segments are let go of.
        keeping();
        assert_eq!(send(&shard, &requests[3]), Ok(Took::Now));
        assert!(committed(17) && until(&|| segments() == 0));
        assert_eq!(kept(), 4);
        // Two commits more that cannot, and the server is killed as it
        // stands. The second named the first's segment with its own: the
        // server that starts reads neither into the table again, keeps
        // what their requests are remembered by from the files before it
        // deletes them, and knows each of them when it is sent again.
        no_keeping();
        assert_eq!(send(&shard, &requests[4]), Ok(Took::Now));
        assert!(committed(21));
        let sixth = logs(6);
        assert_eq!(send(&shard, &sixth), Ok(Took::Now));
        assert!(committed(27));
        assert_eq!(segments(), 2);
        std::mem::forget((shard, tables, engine));
        keeping();
        let (_metrics, engine, tables, shard) = begun(&flags);
        for request in requests.iter().chain([&sixth]) {
            assert_eq!(send(&shard, request), Ok(Took::Before));
        }
        assert_eq!((segments(), kept()), (0, 6));
        drop(shard);
        tables.unwrap().shutdown().unwrap();
        engine.shutdown().unwrap();
        assert_eq!(rows_at(&dir.join("root/acme/logs")), Some(27));
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_request_whose_sender_goes_away_before_its_answer_is_counted_with_its_rows() {
        let dir = scratch("gone");
        let (root, wal) = (format!("file://{}", dir.join("root").display()), dir.join("wal"));
        let (metrics, engine, tables, shard) = begun(&["--sink", "null", "--tables-root", &root, "--new-tables", "--wal-dir", wal.to_str().unwrap()]);
        assert_eq!(give(&shard, &[(Some("acme.logs"), 5)]), vec![Ok(())]);
        // The next is let go of where it waits for its rows to be in the
        // log, as a request is whose connection has closed.
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async {
            let (header, body) = (HeaderValue::from_static("acme.logs"), logs(3));
            let _ = tokio::time::timeout(Duration::ZERO, take(&shard, Addressed::logs(Some(&header)), body.clone(), Encoding::Identity, body)).await;
            shard.seal_now().await;
        });
        drop(shard);
        tables.unwrap().shutdown().unwrap();
        engine.shutdown().unwrap();
        // Its rows are in the table, and the server says it took them.
        assert_eq!(rows_at(&dir.join("root/acme/logs")), Some(8));
        assert_eq!((metrics.requests.load(Relaxed), metrics.records_in.load(Relaxed)), (2, 8));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_request_waits_only_so_long_for_room_and_is_told_to_send_again() {
        let (metrics, engine, _, shard) = begun(&["--sink", "null", "--no-wal", "--max-wait-secs", "0.2"]);
        // All of the server's memory for requests is held, as it is while
        // its workers cannot go on.
        let held = shard.permits.clone().try_acquire_many_owned(shard.budget).unwrap();
        let began = Instant::now();
        assert_eq!(give(&shard, &[(None, 3)]), vec![Err(StatusCode::TOO_MANY_REQUESTS)]);
        assert!(began.elapsed() >= Duration::from_millis(200) && began.elapsed() < Duration::from_secs(10), "{:?}", began.elapsed());
        assert_eq!((metrics.refused_full.load(Relaxed), metrics.requests.load(Relaxed), metrics.records_in.load(Relaxed)), (1, 0, 0));
        // With room again the same request is taken, and nothing of the
        // one refused is there.
        drop(held);
        assert_eq!(give(&shard, &[(None, 3)]), vec![Ok(())]);
        assert_eq!((metrics.refused_full.load(Relaxed), metrics.requests.load(Relaxed), metrics.records_in.load(Relaxed)), (1, 1, 3));
        drop(shard);
        engine.shutdown().unwrap();
    }

    #[test]
    fn what_is_refused_only_for_now_says_when_to_send_again_and_is_unavailable_over_grpc() {
        // 429 from a server without room, 503 from one that cannot serve.
        for status in [StatusCode::TOO_MANY_REQUESTS, StatusCode::SERVICE_UNAVAILABLE] {
            let said = refused(status, "send again");
            assert_eq!((said.status(), said.headers().get("retry-after").map(|after| after.as_bytes())), (status, Some(&b"1"[..])));
            assert_eq!(grpc_status(status), 14);
        }
        // What is refused for good says nothing of when.
        for (status, over_grpc) in [(StatusCode::BAD_REQUEST, 3), (StatusCode::PAYLOAD_TOO_LARGE, 8), (StatusCode::NOT_FOUND, 5), (StatusCode::UNSUPPORTED_MEDIA_TYPE, 12), (StatusCode::UNAUTHORIZED, 16), (StatusCode::FORBIDDEN, 7)] {
            let said = refused(status, "no");
            assert_eq!((said.status(), said.headers().get("retry-after").is_none(), grpc_status(status)), (status, true, over_grpc));
        }
    }

    /// A thread closes the segments of its other tables at their age though
    /// one table's queue is full and stays so.
    #[test]
    fn a_table_whose_queue_is_full_holds_up_no_other_tables_segments() {
        let dir = scratch("full-queue");
        let root = format!("file://{}", dir.join("root").display());
        let (_metrics, engine, tables, shard) = begun(&["--sink", "null", "--no-wal", "--tables-root", &root, "--new-tables", "--max-segment-age-secs", "0.001"]);
        let memory = Arc::new(Semaphore::new(64));
        let lane = |depth: usize| {
            let (sender, queue) = SegmentSender::to_a_queue(depth);
            (Arc::new(Lane { state: Mutex::new(ShardState { open: None, next_id: 0 }), sender, wal: None, closed: AtomicBool::new(false), used: Default::default(), shape: crate::batch::Shape::Otel, taken: Default::default(), workspace: Arc::from("default"), seed: 0 }), queue)
        };
        let open = |rows: usize| {
            let payload = logs(rows);
            Some(OpenSegment { id: 0, bytes: payload.len(), payloads: vec![payload], from: vec![None], keys: Vec::new(), records: rows as u64, created: Instant::now(), wal_path: None, logged: 0, last_frame: None, permit: memory.clone().try_acquire_many_owned(1).unwrap(), room: PERMIT_BYTES })
        };
        // The table that is full is looked at first or second, whichever
        // way the thread's lanes come.
        let ((full, theirs), (one, ones), (two, twos)) = (lane(1), lane(8), lane(8));
        for (name, lane) in [("0", &one), ("1", &full), ("2", &two)] {
            shard.named.lock().unwrap().insert(name.as_bytes().to_vec(), Arc::downgrade(lane));
        }
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async {
            for round in 1..=3usize {
                for lane in [&full, &one, &two] {
                    // The one with a full queue still has the segment it
                    // waits with from the second round on.
                    if let Ok(mut st) = lane.state.try_lock() {
                        st.open = open(round);
                    }
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
                tokio::time::timeout(Duration::from_secs(10), shard.seal_if_old()).await.expect("the segments of a thread wait behind one table's queue");
                assert_eq!([&ones, &twos].map(|queue| queue.try_recv().map(|segment| segment.records)), [Ok(round as u64), Ok(round as u64)]);
            }
            // The full table's go one after another as there is room, each
            // once.
            for rows in [1, 2] {
                let segment = tokio::time::timeout(Duration::from_secs(10), theirs.recv_async()).await.expect("a segment").unwrap();
                assert_eq!(segment.records, rows);
            }
            assert!(theirs.is_empty());
        });
        drop(shard);
        tables.unwrap().shutdown().unwrap();
        engine.shutdown().unwrap();
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A table whose files the store refuses, with as much waiting as may:
    /// its requests are answered 429 before anything of them is taken, in
    /// every writing of them, and told when to come again; the server's
    /// other tables' are taken, and its own once the store takes its files.
    #[test]
    fn requests_for_a_table_whose_files_the_store_refuses_are_told_to_wait_and_no_others() {
        let dir = scratch("refused-table");
        let root = format!("file://{}", dir.join("root").display());
        let (metrics, engine, tables, shard) = begun(&["--sink", "null", "--no-wal", "--tables-root", &root, "--new-tables", "--max-uploads-mb", "16", "--table-idle-secs", "1"]);
        let header = |value: &str| HeaderValue::from_str(value).unwrap();
        let (logs_of, workspace) = (header("acme.logs"), header("acme"));
        let to = |table: Option<&str>| (table.map(header), Signal::Logs);
        let is_stored = |table: Option<&str>, workspace: Option<&HeaderValue>| {
            let (table, signal) = to(table);
            stored(&shard, Addressed { signal, table: table.as_ref(), workspace, untold: None, key: None })
        };
        // By its workspace's name it is the same table.
        assert_eq!(send(&tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap(), &shard, Signal::Logs, None, Some("acme"), logs(3)), Ok(()));
        assert_eq!(give(&shard, &[(Some("acme.logs"), 3), (Some("other.logs"), 3), (None, 3)]), vec![Ok(()); 3]);
        let began = Instant::now();
        while metrics.rows_uploaded.load(Relaxed) < 12 {
            assert!(began.elapsed() < Duration::from_secs(60), "the rows sent are not stored");
            std::thread::sleep(Duration::from_millis(5));
        }
        let lane = shard.known(Addressed::logs(Some(&logs_of))).expect("the table's lane");
        // Refused, and with room for more of its files to wait.
        let some = lane.sender.refused().refused_for_tests(3);
        assert_eq!(metrics.tables_refused_by_store.load(Relaxed), 1);
        assert!(is_stored(Some("acme.logs"), None));
        // With as much as may.
        let more = lane.sender.refused().refused_for_tests(1);
        assert!(!is_stored(Some("acme.logs"), None));
        assert!(is_stored(Some("other.logs"), None) && is_stored(None, None) && is_stored(Some("new.logs"), None));
        assert!(!is_stored(None, Some(&workspace)));
        assert_eq!(metrics.refused_store.load(Relaxed), 2);
        for json in [false, true] {
            let said = told_to_wait(json, NOT_STORED, NOT_STORED_SECS);
            assert_eq!((said.status(), said.headers()["retry-after"].to_str().unwrap()), (StatusCode::TOO_MANY_REQUESTS, "5"));
        }
        // It is not closed for want of requests while that lasts, which
        // would wait for the store with every other table's closing behind
        // it; the other table is.
        let open = |key: &str| tables.as_ref().unwrap().open.blocking_lock().contains_key(key);
        let began = Instant::now();
        while open("other.logs") {
            assert!(began.elapsed() < Duration::from_secs(60), "the other table is still open");
            std::thread::sleep(Duration::from_millis(20));
        }
        // Asked for a moment after the other, and as long ago now.
        std::thread::sleep(Duration::from_millis(1500));
        assert!(open("acme.logs"));
        // The store takes one.
        lane.sender.refused().taken_for_tests();
        assert!(is_stored(Some("acme.logs"), None));
        assert_eq!((metrics.refused_store.load(Relaxed), metrics.tables_refused_by_store.load(Relaxed)), (2, 0));
        drop((some, more, lane, shard));
        tables.unwrap().shutdown().unwrap();
        engine.shutdown().unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A table far too many rows of which wait for the merges of its old
    /// files: its requests wait as they do for room, and are then told to
    /// send again, over HTTP and over gRPC, with nothing of them taken; one
    /// that waits when fewer rows do is taken. The server's other tables'
    /// are taken as ever. And it is not closed for want of requests while
    /// that lasts, which would end the merges it waits for.
    #[test]
    fn requests_for_a_table_too_far_behind_wait_and_are_then_told_to_send_again_and_no_others() {
        let dir = scratch("behind-table");
        let root = format!("file://{}", dir.join("root").display());
        let (metrics, engine, tables, shard) = begun(&["--sink", "null", "--no-wal", "--tables-root", &root, "--new-tables", "--max-wait-secs", "2", "--table-idle-secs", "1", "--merge-old-refuse-rows", "1000", "--merge-old-refuse-after-secs", "0"]);
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let committed = |rows: u64| {
            let began = Instant::now();
            while metrics.rows_committed.load(Relaxed) < rows || metrics.uncommitted_batches.load(Relaxed) > 0 {
                assert!(began.elapsed() < Duration::from_secs(60), "the rows sent are not committed");
                std::thread::sleep(Duration::from_millis(5));
            }
            // The merges are planned after the commit.
            std::thread::sleep(Duration::from_millis(200));
        };
        assert_eq!(give(&shard, &[(Some("acme.logs"), 3), (Some("other.logs"), 3)]), vec![Ok(()); 2]);
        committed(6);
        let behind = shard.known(Addressed::logs(Some(&HeaderValue::from_static("acme.logs")))).expect("the table's lane").sender.behind().expect("its merges").clone();
        let framed = |message: Bytes| Bytes::from([&[0][..], &(message.len() as u32).to_be_bytes(), &message].concat());
        let to = |table: &'static str, grpc: bool| {
            let (path, body, said_as) = if grpc { (Signal::Logs.routes().1, framed(logs(2)), "application/grpc") } else { (Signal::Logs.routes().0, logs(2), "application/x-protobuf") };
            let shard = shard.clone();
            async move {
                let began = Instant::now();
                let (status, _, _, grpc) = posted(&shard, grpc, path, &[("content-type", said_as), (TABLE_HEADER, table)], body).await;
                (status.as_u16(), grpc, began.elapsed())
            }
        };
        behind.look(0, 0, Instant::now());
        behind.look(1000, 0, Instant::now());
        assert_eq!(metrics.tables_refused_behind.load(Relaxed), 1);
        let (requests, wait) = (metrics.requests.load(Relaxed), Duration::from_secs(2));
        let (http, grpc, other) = rt.block_on(async { tokio::join!(to("acme.logs", false), to("acme.logs", true), to("other.logs", false)) });
        assert!(http.0 == 429 && http.2 >= wait, "{http:?}");
        assert!(grpc.0 == 200 && grpc.1.as_deref() == Some("14") && grpc.2 >= wait, "{grpc:?}");
        assert!(other.0 == 200 && other.2 < wait, "{other:?}");
        assert_eq!((metrics.refused_behind.load(Relaxed), metrics.rejected.load(Relaxed), metrics.requests.load(Relaxed)), (2, 2, requests + 1));
        for json in [false, true] {
            assert_eq!(told_to_wait(json, BEHIND, BEHIND_SECS).headers()["retry-after"].to_str().unwrap(), "5");
        }
        // The other table is closed, for want of requests, and this one not.
        let open = |key: &str| tables.as_ref().unwrap().open.blocking_lock().contains_key(key);
        let began = Instant::now();
        while open("other.logs") {
            assert!(began.elapsed() < Duration::from_secs(60), "the other table is still open");
            std::thread::sleep(Duration::from_millis(20));
        }
        std::thread::sleep(Duration::from_millis(1500));
        assert!(open("acme.logs") && behind.refuses());
        // Fewer rows wait while a request does.
        let ((status, _, waited), ()) = rt.block_on(async {
            tokio::join!(to("acme.logs", false), async {
                tokio::time::sleep(Duration::from_millis(300)).await;
                behind.look(999, 0, Instant::now());
            })
        });
        assert!(status == 200 && waited >= Duration::from_millis(200), "{status} {waited:?}");
        assert_eq!((metrics.refused_behind.load(Relaxed), metrics.tables_refused_behind.load(Relaxed)), (2, 0));
        // The connections' tasks have the shard too.
        drop((rt, shard));
        tables.unwrap().shutdown().unwrap();
        engine.shutdown().unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A server whose requests may wait for room for as long as it takes
    /// answers one for a table too far behind all the same: what that waits
    /// for may take hours, and a sender that is not answered knows nothing.
    #[test]
    fn a_request_for_a_table_too_far_behind_is_answered_where_one_may_wait_for_ever() {
        let dir = scratch("behind-for-ever");
        let root = format!("file://{}", dir.join("root").display());
        let (metrics, engine, tables, shard) = begun(&["--sink", "null", "--no-wal", "--tables-root", &root, "--new-tables", "--max-wait-secs", "0", "--merge-old-refuse-rows", "1000", "--merge-old-refuse-after-secs", "0"]);
        assert_eq!(give(&shard, &[(Some("acme.logs"), 3)]), vec![Ok(())]);
        // The merges are planned after the commit, and say then how many wait.
        let sent = Instant::now();
        while metrics.rows_committed.load(Relaxed) < 3 || metrics.uncommitted_batches.load(Relaxed) > 0 {
            assert!(sent.elapsed() < Duration::from_secs(60), "the rows sent are not committed");
            std::thread::sleep(Duration::from_millis(5));
        }
        std::thread::sleep(Duration::from_millis(200));
        let table = HeaderValue::from_static("acme.logs");
        let behind = shard.known(Addressed::logs(Some(&table))).expect("the table's lane").sender.behind().expect("its merges").clone();
        behind.look(0, 0, Instant::now());
        behind.look(1000, 0, Instant::now());
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let began = Instant::now();
        let takes = rt.block_on(async { tokio::time::timeout(BEHIND_WAIT * 5, keeps_up(&shard, Addressed::logs(Some(&table)))).await });
        assert!(takes == Ok(false) && began.elapsed() >= BEHIND_WAIT, "{takes:?} after {:?}", began.elapsed());
        assert_eq!(metrics.refused_behind.load(Relaxed), 1);
        drop((rt, shard));
        tables.unwrap().shutdown().unwrap();
        engine.shutdown().unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A server that is not told how many rows may wait never asks whether a
    /// table's senders are to be told to send again, however many do.
    #[test]
    fn a_server_that_is_not_told_to_refuse_a_table_never_asks_whether_to() {
        use crate::behind::Refusal;
        let secs = Duration::from_secs;
        for (n, (args, refusal)) in [
            (&[][..], Refusal { from: 0, after: secs(600) }),
            (&["--merge-old-refuse-after-secs", "2"], Refusal { from: 0, after: secs(2) }),
            (&["--merge-old-refuse-rows", "1000"], Refusal { from: 1000, after: secs(600) }),
            (&["--merge-old-refuse-rows", "1000", "--merge-old-refuse-after-secs=-1"], Refusal { from: 1000, after: secs(0) }),
        ]
        .into_iter()
        .enumerate()
        {
            let dir = scratch(&format!("behind-never-{n}"));
            let root = format!("file://{}", dir.join("root").display());
            let (metrics, engine, tables, shard) = begun(&[&["--sink", "null", "--no-wal", "--tables-root", &root, "--new-tables"], args].concat());
            assert_eq!(give(&shard, &[(Some("acme.logs"), 3)]), vec![Ok(())]);
            let behind = shard.known(Addressed::logs(Some(&HeaderValue::from_static("acme.logs")))).expect("the table's lane").sender.behind().expect("its merges").clone();
            // The merges are planned after the commit.
            let sent = Instant::now();
            while metrics.rows_committed.load(Relaxed) < 3 || (refusal.from > 0 && behind.told().1 == 0) {
                assert!(sent.elapsed() < Duration::from_secs(60), "the rows sent are not committed, or nothing is planned");
                std::thread::sleep(Duration::from_millis(5));
            }
            std::thread::sleep(Duration::from_millis(200));
            for waiting in [0, u64::MAX, u64::MAX] {
                behind.look(waiting, 0, Instant::now());
            }
            let (told, asked) = behind.told();
            assert_eq!((told, asked > 3, asked > 0, behind.refuses()), (refusal, refusal.from > 0, refusal.from > 0, refusal == Refusal { from: 1000, after: secs(0) }), "{args:?}: asked {asked} times");
            drop((behind, shard));
            tables.unwrap().shutdown().unwrap();
            engine.shutdown().unwrap();
            std::fs::remove_dir_all(&dir).unwrap();
        }
    }

    #[test]
    fn a_segment_reaches_the_workers_though_the_request_that_closed_it_has_gone() {
        let (sender, queue) = SegmentSender::to_a_queue(1);
        let lane = Lane { state: Mutex::new(ShardState { open: None, next_id: 0 }), sender, wal: None, closed: AtomicBool::new(false), used: Default::default(), shape: crate::batch::Shape::Otel, taken: Default::default(), workspace: Arc::from("default"), seed: 0 };
        let memory = Arc::new(Semaphore::new(8));
        let open = |id: u64, rows: usize| {
            let payload = logs(rows);
            Some(OpenSegment { id, bytes: payload.len(), payloads: vec![payload], from: vec![None], keys: Vec::new(), records: rows as u64, created: Instant::now(), wal_path: None, logged: 0, last_frame: None, permit: memory.clone().try_acquire_many_owned(1).unwrap(), room: PERMIT_BYTES })
        };
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async {
            let mut st = lane.state.lock().await;
            st.open = open(0, 1);
            lane.seal(&mut st).await;
            // The queue is full now. The request that closes the next
            // segment waits for it, and is dropped where it waits.
            st.open = open(1, 2);
            assert!(tokio::time::timeout(Duration::from_millis(50), lane.seal(&mut st)).await.is_err());
            assert!(st.open.is_none());
            drop(st);
            assert_eq!(queue.recv_async().await.unwrap().records, 1);
            let after = tokio::time::timeout(Duration::from_secs(10), queue.recv_async()).await.expect("the segment whose request had gone").unwrap();
            assert_eq!(after.records, 2);
            // Its memory is given back by whoever decodes it, as any segment's.
            drop(after);
            assert_eq!(memory.available_permits(), 8);
        });
    }

    #[test]
    fn at_its_limit_the_table_longest_without_a_request_gives_way() {
        let dir = scratch("room");
        let root = format!("file://{}", dir.join("root").display());
        let (metrics, engine, tables, shard) = begun(&["--sink", "null", "--no-wal", "--tables-root", &root, "--new-tables", "--max-tables", "2", "--table-idle-secs", "0", "--table-evict-secs", "0.3"]);
        // A third table is one more than the server may have open.
        assert_eq!(give(&shard, &[(Some("a"), 1), (Some("b"), 2), (Some("c"), 4)]), vec![Ok(()), Ok(()), Err(StatusCode::SERVICE_UNAVAILABLE)]);
        // Its sender sends again until a table gives way: that is a, which
        // no request names, and not b, which one names each time.
        let (began, mut times) = (Instant::now(), 0u64);
        loop {
            std::thread::sleep(Duration::from_millis(50));
            times += 1;
            let answers = give(&shard, &[(Some("b"), 1), (Some("c"), 4)]);
            assert_eq!(answers[0], Ok(()));
            if answers[1] == Ok(()) {
                break;
            }
            assert_eq!(answers[1], Err(StatusCode::SERVICE_UNAVAILABLE));
            assert!(began.elapsed() < Duration::from_secs(30), "no table gave way");
        }
        assert!(times > 1, "a table gave way that had just had a request");
        assert_eq!((metrics.tables_closed.load(Relaxed), metrics.tables_open.load(Relaxed)), (1, 2));
        drop(shard);
        tables.unwrap().shutdown().unwrap();
        engine.shutdown().unwrap();
        assert_eq!(rows_at(&dir.join("root/default/a")), Some(1));
        assert_eq!(rows_at(&dir.join("root/default/b")), Some(2 + times));
        assert_eq!(rows_at(&dir.join("root/default/c")), Some(4));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_request_whose_lane_was_closed_under_it_asks_for_the_table_again() {
        let dir = scratch("under");
        let (root, wal) = (format!("file://{}", dir.join("root").display()), dir.join("wal"));
        let (metrics, engine, tables, shard) = begun(&["--sink", "null", "--tables-root", &root, "--new-tables", "--wal-dir", wal.to_str().unwrap(), "--table-idle-secs", "0.2"]);
        assert_eq!(give(&shard, &[(Some("acme.logs"), 3)]), vec![Ok(())]);
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let said = |answer: Result<bool, Refusal>| answer.map_err(|Refusal(status, _)| status);
        let header = HeaderValue::from_static("acme.logs");
        // A request that has found its lane and not reached it yet, as the
        // table is closed for want of others.
        let lane = rt.block_on(shard.lane(Addressed::logs(Some(&header)))).map_err(|Refusal(status, _)| status).unwrap();
        let began = Instant::now();
        while !lane.closed.load(Relaxed) {
            assert!(began.elapsed() < Duration::from_secs(30), "the table was not closed");
            std::thread::sleep(Duration::from_millis(10));
        }
        // The lane takes nothing more, and the request is not counted.
        let body = logs(4);
        assert_eq!(said(rt.block_on(accept(&shard, &lane, body.clone(), Encoding::Identity, body.clone(), body.len() as u64, None, None)).map(|took| took.is_some())), Ok(false));
        assert_eq!(metrics.records_in.load(Relaxed), 3);
        drop(lane);
        // Asked for again, the table is opened once it has been closed, and
        // takes the rows.
        assert_eq!(said(rt.block_on(take(&shard, Addressed::logs(Some(&header)), body.clone(), Encoding::Identity, body)).map(|_| true)), Ok(true));
        rt.block_on(shard.seal_now());
        assert_eq!(closed(&metrics, 1), 1);
        drop(shard);
        tables.unwrap().shutdown().unwrap();
        engine.shutdown().unwrap();
        assert_eq!(rows_at(&dir.join("root/acme/logs")), Some(7));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_start_goes_on_at_damage_in_its_log_and_keeps_the_file_and_stops_where_it_is_told_to() {
        use clap::Parser;
        let dir = scratch("log-damage");
        let wal = dir.join("wal");
        // What an earlier run left: three requests in one segment, and one
        // byte of the second is no longer what was written.
        let (a, b, c) = (logs(3), logs(5), logs(7));
        let frames = [crate::wal::frame_of(&a, Encoding::Identity, None), crate::wal::frame_of(&b, Encoding::Identity, None), crate::wal::frame_of(&c, Encoding::Identity, None)];
        let mut left = frames.concat();
        left[frames[0].len() + crate::wal::FRAME_HEADER + 4] ^= 0x20;
        let path = wal.join("shard-00").join("0000000000001-00000000.wal");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, &left).unwrap();
        let flags = ["serve", "--ingest-threads", "1", "--workers", "2", "--remember-requests", "0", "--sink", "null", "--wal-dir", wal.to_str().unwrap()];
        let kept = wal.join(crate::wal::DAMAGED_DIR).join("shard-00+0000000000001-00000000.wal.kept");
        // Told to stop at damage, the start stops, says which file and
        // where, and leaves the file as it is: nothing is kept either.
        let asked = Asked::parse_from(flags.iter().chain(&["--wal-stop-at-damage"]));
        let err = format!("{:#}", begin(&asked.serve, &Arc::new(Metrics::default())).err().expect("a start told to stop on a damaged log"));
        assert!(err.contains(&format!("the log is damaged in {}", path.display())), "{err}");
        assert!(err.contains(&format!("the {} bytes from byte {} are no whole request", frames[1].len(), frames[0].len())), "{err}");
        assert!(err.contains("--wal-stop-at-damage"), "{err}");
        assert_eq!(std::fs::read(&path).unwrap(), left);
        assert!(!wal.join(crate::wal::DAMAGED_DIR).exists());
        // Told nothing, it goes on: the requests that can be read are
        // replayed, the file is kept as it was found, and what was left
        // out is counted where a scrape sees it.
        let asked = Asked::parse_from(flags);
        let metrics = Arc::new(Metrics::default());
        let (engine, _, shards) = begin(&asked.serve, &metrics).unwrap();
        assert_eq!(metrics.records_in.load(Relaxed), 10);
        let counted = |metrics: &Metrics| (metrics.wal_damaged_files.load(Relaxed), metrics.wal_damaged_bytes.load(Relaxed), metrics.wal_damaged_kept_bytes.load(Relaxed));
        assert_eq!(counted(&metrics), (1, frames[1].len() as u64, left.len() as u64));
        assert_eq!(std::fs::read(&kept).unwrap(), left);
        let scrape = crate::metrics::prometheus(&metrics.snapshot());
        assert!(scrape.contains("siglake_wal_damaged_files 1\n") && scrape.contains(&format!("siglake_wal_damaged_bytes {}\n", frames[1].len())), "{scrape}");
        assert!(scrape.contains(&format!("siglake_wal_damaged_kept_bytes {}\n", left.len())), "{scrape}");
        drop(shards);
        engine.shutdown().unwrap();
        // Its rows committed, the log has let go of the file. What was
        // kept is there byte for byte, and the start after finds nothing
        // damaged and counts what is kept still: it shows until somebody
        // clears it away.
        assert!(!path.exists());
        assert_eq!(std::fs::read(&kept).unwrap(), left);
        let metrics = Arc::new(Metrics::default());
        let (engine, _, shards) = begin(&asked.serve, &metrics).unwrap();
        assert_eq!((metrics.records_in.load(Relaxed), counted(&metrics)), (0, (0, 0, left.len() as u64)));
        drop(shards);
        engine.shutdown().unwrap();
        assert_eq!(std::fs::read(&kept).unwrap(), left);
        assert_eq!(std::fs::read_dir(wal.join(crate::wal::DAMAGED_DIR)).unwrap().count(), 1);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn what_is_kept_of_damaged_files_is_counted_until_it_is_cleared_away_with_no_start_between() {
        let dir = scratch("damaged-watched");
        let kept = dir.join(crate::wal::DAMAGED_DIR);
        std::fs::create_dir_all(&kept).unwrap();
        std::fs::write(kept.join("shard-00+0000000000001-00000000.wal.kept"), [7u8; 300]).unwrap();
        let (metrics, stop) = (Arc::new(Metrics::default()), Arc::new(AtomicBool::new(false)));
        watch_damaged(metrics.clone(), dir.clone(), stop.clone(), Duration::from_millis(5)).unwrap();
        let shows = |bytes: u64| {
            let until = Instant::now() + Duration::from_secs(20);
            while metrics.wal_damaged_kept_bytes.load(Relaxed) != bytes && Instant::now() < until {
                std::thread::sleep(Duration::from_millis(2));
            }
            metrics.wal_damaged_kept_bytes.load(Relaxed) == bytes
        };
        assert!(shows(300));
        // Another is kept; then somebody clears them away.
        std::fs::write(kept.join("shard-01+0000000000001-00000000.wal.kept"), [7u8; 50]).unwrap();
        assert!(shows(350));
        std::fs::remove_dir_all(&kept).unwrap();
        assert!(shows(0));
        stop.store(true, Relaxed);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_named_tables_log_that_is_damaged_is_gone_on_from_where_it_is_found_and_stops_a_server_told_to() {
        use clap::Parser;
        let dir = scratch("table-log-damage");
        let (root, wal) = (format!("file://{}", dir.join("root").display()), dir.join("wal"));
        let (a, b, c) = (logs(3), logs(5), logs(7));
        let frames = [crate::wal::frame_of(&a, Encoding::Identity, None), crate::wal::frame_of(&b, Encoding::Identity, None), crate::wal::frame_of(&c, Encoding::Identity, None)];
        let mut left = frames.concat();
        left[frames[0].len() + crate::wal::FRAME_HEADER + 4] ^= 0x20;
        let path = wal.join("tables/acme.logs/shard-00").join("0000000000001-00000000.wal");
        let kept = wal.join(crate::wal::DAMAGED_DIR).join("tables+acme.logs+shard-00+0000000000001-00000000.wal.kept");
        let flags = ["serve", "--ingest-threads", "1", "--workers", "2", "--remember-requests", "0", "--max-batch-age-secs", "0.1", "--commit-interval-secs", "0.1", "--sink", "null", "--tables-root", &root, "--new-tables", "--wal-dir", wal.to_str().unwrap()];
        let strict: Vec<&str> = flags.iter().copied().chain(["--wal-stop-at-damage"]).collect();
        // A server that starts and finds the log there, as it does where
        // the catalog was away at its start: nobody has read the log yet.
        let asked = Asked::parse_from(flags);
        let metrics = Arc::new(Metrics::default());
        let (engine, tables, mut shards) = begin(&asked.serve, &metrics).unwrap();
        let (tables, shard) = (tables.unwrap(), shards.remove(0));
        passes_over(&tables);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, &left).unwrap();
        // The first request that names the table has the log read. The
        // table is opened with what can be read of it, the request is
        // taken, and the file is kept as it was found, under the server's
        // directory and a name that says whose it was.
        assert_eq!(give(&shard, &[(Some("acme.logs"), 2), (None, 4)]), vec![Ok(()), Ok(())]);
        assert!(tables.damaged.lock().unwrap().is_empty());
        assert_eq!(metrics.records_in.load(Relaxed), 10 + 2 + 4);
        assert_eq!((metrics.wal_damaged_files.load(Relaxed), metrics.wal_damaged_bytes.load(Relaxed), metrics.wal_damaged_kept_bytes.load(Relaxed)), (1, frames[1].len() as u64, left.len() as u64));
        assert_eq!(std::fs::read(&kept).unwrap(), left);
        drop(shard);
        tables.shutdown().unwrap();
        engine.shutdown().unwrap();
        assert_eq!(rows_at(&dir.join("root/acme/logs")), Some(12));
        assert_eq!(std::fs::read(&kept).unwrap(), left);
        // The same of a server told to stop at damage, which starts with
        // no log of that table to open it by: the table is not opened, and
        // the sender is told to send again.
        std::fs::remove_dir_all(wal.join("tables")).unwrap();
        let asked = Asked::parse_from(&strict);
        let metrics = Arc::new(Metrics::default());
        let (engine, tables, mut shards) = begin(&asked.serve, &metrics).unwrap();
        let (tables, shard) = (tables.unwrap(), shards.remove(0));
        passes_over(&tables);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, &left).unwrap();
        assert_eq!(give(&shard, &[(Some("acme.logs"), 2)]), vec![Err(StatusCode::SERVICE_UNAVAILABLE)]);
        assert_eq!(tables.damaged.lock().unwrap().len(), 1);
        let said = tables.damaged.lock().unwrap().get("acme.logs").cloned().unwrap();
        assert!(said.contains(&format!("the log is damaged in {}", path.display())) && said.contains("--wal-stop-at-damage"), "{said}");
        // The next is told the same with nothing read again, a request for
        // another table is taken, and the opening of the tables left in
        // the log says what was found.
        assert_eq!(give(&shard, &[(Some("acme.logs"), 2), (None, 4)]), vec![Err(StatusCode::SERVICE_UNAVAILABLE), Ok(())]);
        let err = format!("{:#}", tables.reopen(false).err().expect("the opening of a table whose log is damaged"));
        assert!(err.contains("opening the table acme.logs") && err.contains(&said), "{err}");
        assert_eq!(std::fs::read(&path).unwrap(), left);
        // The file is counted as found damaged, once, however often the table is named.
        assert_eq!((metrics.records_in.load(Relaxed), metrics.wal_damaged_files.load(Relaxed)), (4, 1));
        drop(shard);
        tables.shutdown().unwrap();
        engine.shutdown().unwrap();
        // A start that finds it and is told to stop does, and names the
        // table.
        let asked = Asked::parse_from(&strict);
        let err = format!("{:#}", begin(&asked.serve, &Arc::new(Metrics::default())).err().expect("a start told to stop on a damaged log"));
        assert!(err.contains("opening the table acme.logs") && err.contains(&format!("the log is damaged in {}", path.display())), "{err}");
        assert_eq!(std::fs::read(&path).unwrap(), left);
        // Told nothing, it starts with what can be read. The file is the
        // one that was kept before, by what it holds: it is not kept twice.
        let asked = Asked::parse_from(flags);
        let metrics = Arc::new(Metrics::default());
        let (engine, tables, shards) = begin(&asked.serve, &metrics).unwrap();
        assert_eq!(metrics.records_in.load(Relaxed), 10);
        drop(shards);
        tables.unwrap().shutdown().unwrap();
        engine.shutdown().unwrap();
        assert_eq!(rows_at(&dir.join("root/acme/logs")), Some(22));
        assert_eq!((std::fs::read(&kept).unwrap(), std::fs::read_dir(wal.join(crate::wal::DAMAGED_DIR)).unwrap().count()), (left, 1));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_table_that_cannot_be_opened_is_left_alone_longer_each_time_and_the_others_are_opened() {
        use clap::Parser;
        let dir = scratch("table-left-alone");
        let (root, wal) = (format!("file://{}", dir.join("root").display()), dir.join("wal"));
        let flags = [
            "serve", "--ingest-threads", "1", "--workers", "2", "--remember-requests", "0", "--max-batch-age-secs", "0.1", "--commit-interval-secs", "0.1", "--sink", "null", "--tables-root", &root, "--new-tables", "--wal-dir",
            wal.to_str().unwrap(),
        ];
        // A server that started with no table's log to read, as one does
        // that starts while the catalog is away.
        let asked = Asked::parse_from(flags);
        let metrics = Arc::new(Metrics::default());
        let (engine, tables, shards) = begin(&asked.serve, &metrics).unwrap();
        let tables = tables.unwrap();
        passes_over(&tables);
        // Then the logs of many tables, three times as many as a look
        // opens at once, and the first by its name cannot be opened, for
        // a reason of its own. Nothing is known of it before the look
        // that finds it so. Its opening fails at its first line: it has
        // failed before another's opening has got anywhere, however fast
        // the machine, and a look that ended at the first table it could
        // not open would have opened fifteen of the others at the most.
        const OTHERS: usize = 3 * AT_ONCE;
        let file = |table: &str| wal.join("tables").join(table).join("shard-00").join("0000000000001-00000000.wal");
        let put = |table: &str, rows: usize| {
            std::fs::create_dir_all(file(table).parent().unwrap()).unwrap();
            std::fs::write(file(table), crate::wal::frame_of(&logs(rows), Encoding::Identity, None)).unwrap();
        };
        put("acme.a", 3);
        for n in 0..OTHERS {
            put(&format!("acme.t{n:02}"), 2);
        }
        OPENING_FAILS_FOR.lock().unwrap().push((wal.clone(), "acme.a".to_string()));
        let failures = || tables.unopened.lock().unwrap().get("acme.a").map(|before| before.failures);
        let not_before = || tables.unopened.lock().unwrap().get("acme.a").unwrap().not_before;
        // The looks go by this clock, and not by how fast they are run.
        let began = Instant::now();
        let now = std::cell::Cell::new(began);
        let look = || tables.reopen_by(false, &|| now.get());
        // The look says which table could not be opened, and opens every
        // other, those after the sixteenth too.
        let err = format!("{:#}", look().err().expect("a table that cannot be opened"));
        assert!(err.contains("opening the table acme.a") && err.contains("made to fail"), "{err}");
        assert_eq!((tables.open.blocking_lock().len(), metrics.records_in.load(Relaxed), failures()), (OTHERS, 2 * OTHERS as u64, Some(1)));
        assert_eq!(not_before(), began + AFTER_UNOPENED);
        // A look before the wait is over leaves the table alone, with no
        // engine started for it, and says what the last one found.
        for at in [began, began + AFTER_UNOPENED - Duration::from_millis(1)] {
            now.set(at);
            let err = format!("{:#}", look().err().expect("the same"));
            assert!(err.contains("the table acme.a could not be opened, and is left alone for a while") && err.contains("made to fail"), "{err}");
            assert_eq!(failures(), Some(1));
        }
        // At its end it is tried again, and left alone twice as long.
        now.set(began + AFTER_UNOPENED);
        assert!(look().is_err());
        assert_eq!((failures(), not_before()), (Some(2), now.get() + AFTER_UNOPENED * 2));
        now.set(not_before() - Duration::from_millis(1));
        assert!(look().is_err());
        assert_eq!(failures(), Some(2));
        // It fails no longer: the look after the wait opens the table,
        // with its rows once, and forgets that it could not.
        OPENING_FAILS_FOR.lock().unwrap().retain(|(log, _)| log != &wal);
        now.set(not_before());
        look().unwrap();
        assert_eq!((tables.open.blocking_lock().len(), metrics.records_in.load(Relaxed), failures()), (OTHERS + 1, 3 + 2 * OTHERS as u64, None));
        drop(shards);
        tables.shutdown().unwrap();
        engine.shutdown().unwrap();
        for (table, rows) in [("a".to_string(), 3), ("t00".to_string(), 2), (format!("t{:02}", OTHERS - 1), 2)] {
            assert_eq!(rows_at(&dir.join(format!("root/acme/{table}"))), Some(rows));
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_table_not_opened_because_the_catalog_was_away_is_not_left_alone_longer_each_time() {
        use clap::Parser;
        let dir = scratch("table-catalog-away");
        let (root, wal) = (format!("file://{}", dir.join("root").display()), dir.join("wal"));
        let flags = [
            "serve", "--ingest-threads", "1", "--workers", "2", "--remember-requests", "0", "--max-batch-age-secs", "0.1", "--commit-interval-secs", "0.1", "--sink", "null", "--tables-root", &root, "--new-tables", "--wal-dir",
            wal.to_str().unwrap(),
        ];
        let asked = Asked::parse_from(flags);
        let metrics = Arc::new(Metrics::default());
        let (engine, tables, shards) = begin(&asked.serve, &metrics).unwrap();
        let tables = tables.unwrap();
        passes_over(&tables);
        // The log of a table, found while the catalog is away, which is
        // what the look after a start is for.
        let file = wal.join("tables").join("acme.while_away").join("shard-00").join("0000000000001-00000000.wal");
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(&file, crate::wal::frame_of(&logs(3), Encoding::Identity, None)).unwrap();
        CATALOG_AWAY_FOR.lock().unwrap().push("acme.while_away".to_string());
        let before = || tables.unopened.lock().unwrap().get("acme.while_away").map(|before| (before.failures, before.not_before));
        let now = std::cell::Cell::new(Instant::now());
        let look = || tables.reopen_by(false, &|| now.get());
        // Look after look, a wait apart, as long as an outage lasts: tried
        // at each, and left alone no longer after the tenth than after
        // the first.
        for _ in 0..10 {
            let err = format!("{:#}", look().err().expect("a table that cannot be opened"));
            assert!(err.contains("opening the table acme.while_away") && err.contains("the catalog was made to be away"), "{err}");
            assert_eq!(before(), Some((0, now.get() + AFTER_UNOPENED)));
            now.set(now.get() + AFTER_UNOPENED);
        }
        // The catalog answers: the next look opens the table.
        CATALOG_AWAY_FOR.lock().unwrap().retain(|table| table != "acme.while_away");
        look().unwrap();
        assert_eq!((tables.open.blocking_lock().len(), metrics.records_in.load(Relaxed), before()), (1, 3, None));
        // And the store's own word that it did not answer is the same;
        // that a table is not there is not.
        let unanswered = anyhow::Error::new(object_store::Error::Generic { store: "told", source: "Server returned non-2xx status code: 503 Service Unavailable".into() }).context("read the table's metadata");
        let absent = anyhow::Error::new(object_store::Error::NotFound { path: "acme/logs/metadata".to_string(), source: "no such object".into() }).context("read the table's metadata");
        assert!(not_its_own(&unanswered) && !not_its_own(&absent) && !not_its_own(&anyhow::anyhow!("made to fail")));
        drop(shards);
        tables.shutdown().unwrap();
        engine.shutdown().unwrap();
        assert_eq!(rows_at(&dir.join("root/acme/while_away")), Some(3));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_table_a_request_is_opening_is_not_open_to_a_look_until_it_is() {
        use clap::Parser;
        let dir = scratch("table-being-opened");
        let (root, wal) = (format!("file://{}", dir.join("root").display()), dir.join("wal"));
        let flags = [
            "serve", "--ingest-threads", "1", "--workers", "2", "--remember-requests", "0", "--max-batch-age-secs", "0.1", "--commit-interval-secs", "0.1", "--sink", "null", "--tables-root", &root, "--new-tables", "--wal-dir",
            wal.to_str().unwrap(),
        ];
        let asked = Asked::parse_from(flags);
        let metrics = Arc::new(Metrics::default());
        let (engine, tables, shards) = begin(&asked.serve, &metrics).unwrap();
        let tables = tables.unwrap();
        passes_over(&tables);
        let file = |table: &str| wal.join("tables").join(table).join("shard-00").join("0000000000001-00000000.wal");
        for (table, rows) in [("acme.asked_for", 3), ("acme.other", 5)] {
            std::fs::create_dir_all(file(table).parent().unwrap()).unwrap();
            std::fs::write(file(table), crate::wal::frame_of(&logs(rows), Encoding::Identity, None)).unwrap();
        }
        // A request is opening one of two tables with rows left in the
        // log, and has not read its log yet. The look opens the other and
        // does not take the first for open: it is not ready.
        let (_done, wait) = watch::channel(false);
        tables.open.blocking_lock().insert("acme.asked_for".to_string(), Slot::Opening(wait));
        let err = format!("{:#}", tables.reopen(false).err().expect("a table that is not open yet"));
        assert!(err.contains("the table acme.asked_for has rows left in the log and is being opened for a request"), "{err}");
        assert_eq!((tables.open.blocking_lock().len(), metrics.records_in.load(Relaxed)), (2, 5));
        // The request's opening fails, and the table is in nobody's hands:
        // the next look opens it. Had the look counted it as open, the
        // server were ready with three acknowledged rows in the log.
        tables.open.blocking_lock().remove("acme.asked_for");
        tables.reopen(false).unwrap();
        assert_eq!((tables.open.blocking_lock().len(), metrics.records_in.load(Relaxed)), (2, 3 + 5));
        // One being opened that has nothing in the log is nothing to wait for.
        let (_done, wait) = watch::channel(false);
        tables.open.blocking_lock().insert("acme.new".to_string(), Slot::Opening(wait));
        std::fs::create_dir_all(wal.join("tables").join("acme.new").join("shard-00")).unwrap();
        tables.reopen(false).unwrap();
        tables.open.blocking_lock().remove("acme.new");
        drop(shards);
        tables.shutdown().unwrap();
        engine.shutdown().unwrap();
        for (table, rows) in [("asked_for", 3), ("other", 5)] {
            assert_eq!(rows_at(&dir.join(format!("root/acme/{table}"))), Some(rows));
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_reason_a_server_is_not_ready_for_is_said_when_it_is_not_the_one_last_said_and_that_is_held_to_a_size() {
        let began = Instant::now();
        let at = |secs: u64| began + Duration::from_secs(secs);
        // A reason is said once, however long it stays, and another at
        // the pass that finds it, though it is not the first.
        let mut unready = Unready::default();
        assert!(unready.says("the catalog is away", at(0)));
        assert!((1..3600).all(|sec| !unready.says("the catalog is away", at(sec))));
        assert!(unready.says("a table's log is damaged", at(3600)));
        assert!(!unready.says("a table's log is damaged", at(3601)));
        // Two reasons that take turns at every pass for an hour, as those
        // of a table that is tried and then left alone do. Each is said
        // when it is not the one last said and the wait is over, which
        // is twice as long after each line: in the end a line a minute.
        let mut unready = Unready::default();
        let said: Vec<u64> = (0..3600).filter(|sec| unready.says(if sec % 2 == 0 { "tried" } else { "left alone" }, at(*sec))).collect();
        assert_eq!((&said[..9], said.len()), (&[0, 1, 2, 5, 10, 19, 36, 69, 130][..], 65), "{said:?}");
        assert!(said.windows(2).all(|pair| pair[1] - pair[0] <= 61), "{said:?}");
        // A reason that comes after them and stays is said within a
        // minute of its coming.
        let then = (3600..3700).find(|sec| unready.says("the store does not answer", at(*sec))).unwrap();
        assert!(then <= 3660, "{then}");
    }

    #[test]
    fn a_server_that_waited_for_the_catalog_says_the_damage_it_finds_then_and_not_only_its_first_reason() {
        use clap::Parser;
        let dir = scratch("unready-says-why");
        let (root, wal) = (format!("file://{}", dir.join("root").display()), dir.join("wal"));
        let flags = [
            "serve", "--ingest-threads", "1", "--workers", "2", "--remember-requests", "0", "--max-batch-age-secs", "0.1", "--commit-interval-secs", "0.1", "--sink", "null", "--tables-root", &root, "--new-tables", "--wal-dir",
            wal.to_str().unwrap(), "--wal-stop-at-damage",
        ];
        let asked = Asked::parse_from(flags);
        let metrics = Arc::new(Metrics::default());
        let (engine, tables, mut shards) = begin(&asked.serve, &metrics).unwrap();
        let (tables, shard) = (tables.unwrap(), shards.remove(0));
        passes_over(&tables);
        // A server that waits for the catalog says so, and not at every
        // pass.
        CATALOG_UNREACHED_AT.lock().unwrap().push(wal.clone());
        let began = Instant::now();
        let at = |secs: u64| began + Duration::from_secs(secs);
        let mut unready = Unready::default();
        let (ready, say) = tables.ready_at(&mut unready, at(0));
        assert!(!ready && say.as_deref().is_some_and(|say| say.starts_with("not ready") && say.contains("the catalog was made to be away")), "{say:?}");
        assert_eq!(tables.ready_at(&mut unready, at(1)), (false, None));
        // While it waits the log of a table comes to be there, with a
        // request in its middle that is none any more.
        let file = wal.join("tables").join("acme.logs").join("shard-00").join("0000000000001-00000000.wal");
        let frames = [crate::wal::frame_of(&logs(3), Encoding::Identity, None), crate::wal::frame_of(&logs(5), Encoding::Identity, None), crate::wal::frame_of(&logs(7), Encoding::Identity, None)];
        let mut damaged = frames.concat();
        damaged[frames[0].len() + frames[1].len() - 1] ^= 0x20;
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(&file, &damaged).unwrap();
        // The catalog answers, and the look that follows finds the
        // damage: told to stop at damage the server does not open the
        // table, and is not ready. That is not the reason it said first,
        // and it is said, with the file: a server that said its first
        // reason only stayed unready from here on with no word of why.
        CATALOG_UNREACHED_AT.lock().unwrap().retain(|log| log != &wal);
        let (ready, say) = tables.ready_at(&mut unready, at(2));
        let say = say.expect("a reason that is not the one last said");
        assert!(!ready && say.starts_with("not ready") && say.contains("opening the table acme.logs") && say.contains(&format!("the log is damaged in {}", file.display())), "{say}");
        // A request that names the table is told to send again, and that
        // the server's log says where: it does.
        assert_eq!(give(&shard, &[(Some("acme.logs"), 2)]), vec![Err(StatusCode::SERVICE_UNAVAILABLE)]);
        drop(shard);
        tables.shutdown().unwrap();
        engine.shutdown().unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn each_table_not_opened_for_a_reason_of_its_own_is_said_once_and_eight_at_a_look() {
        let now = Instant::now();
        let not_opened = |said: &str, own: bool| Unopened { failures: 1, not_before: now, said: said.to_string(), own, told: None };
        // Two tables, each with its reason: a line for each, in the order
        // of their names, and at the next look none.
        let mut unopened: HashMap<String, Unopened> =
            [("acme.b", "the log is damaged in b"), ("acme.a", "the log is damaged in a")].into_iter().map(|(table, said)| (table.to_string(), not_opened(said, true))).collect();
        assert_eq!(
            Tables::unsaid(&mut unopened),
            vec![
                "the table acme.a has rows left in the log and could not be opened: the log is damaged in a".to_string(),
                "the table acme.b has rows left in the log and could not be opened: the log is damaged in b".to_string()
            ]
        );
        assert!(Tables::unsaid(&mut unopened).is_empty());
        // What was last said of a table is kept apart from what the last
        // look found: a failure for the catalog's sake between two of the
        // table's own does not have it said again, and another reason of
        // its own does.
        let found = |unopened: &mut HashMap<String, Unopened>, said: &str, own: bool| {
            let before = unopened.get_mut("acme.a").unwrap();
            (before.said, before.own) = (said.to_string(), own);
        };
        found(&mut unopened, "the catalog was made to be away", false);
        assert!(Tables::unsaid(&mut unopened).is_empty());
        found(&mut unopened, "the log is damaged in a", true);
        assert!(Tables::unsaid(&mut unopened).is_empty());
        found(&mut unopened, "the disk gave an error", true);
        assert_eq!(Tables::unsaid(&mut unopened), vec!["the table acme.a has rows left in the log and could not be opened: the disk gave an error".to_string()]);
        assert!(Tables::unsaid(&mut unopened).is_empty());
        // One not opened because the catalog was away has no line of its
        // own: that is the look's reason, and every table's.
        unopened.insert("acme.c".to_string(), not_opened("the catalog was made to be away", false));
        assert!(Tables::unsaid(&mut unopened).is_empty());
        // Twenty: eight at a look and how many are left, until each was
        // said once.
        let mut unopened: HashMap<String, Unopened> = (0..20).map(|n| (format!("acme.t{n:02}"), not_opened(&format!("made to fail {n}"), true))).collect();
        let more = |left: usize| format!("{left} tables more with rows left in the log could not be opened, each for a reason of its own: they are said at the looks after this one, eight at a look");
        let first = Tables::unsaid(&mut unopened);
        assert_eq!(first.len(), 9);
        assert_eq!(first[0], "the table acme.t00 has rows left in the log and could not be opened: made to fail 0");
        assert_eq!(first[7], "the table acme.t07 has rows left in the log and could not be opened: made to fail 7");
        assert_eq!(first[8], more(12));
        let second = Tables::unsaid(&mut unopened);
        assert_eq!((second.len(), second[0].starts_with("the table acme.t08 "), second[8].clone()), (9, true, more(4)));
        let third = Tables::unsaid(&mut unopened);
        assert_eq!((third.len(), third[3].starts_with("the table acme.t19 ")), (4, true));
        assert!(Tables::unsaid(&mut unopened).is_empty());
    }

    #[test]
    fn a_second_table_whose_log_is_damaged_is_said_as_the_first_is_and_each_once() {
        use clap::Parser;
        let dir = scratch("unready-two-tables");
        let (root, wal) = (format!("file://{}", dir.join("root").display()), dir.join("wal"));
        let flags = [
            "serve", "--ingest-threads", "1", "--workers", "2", "--remember-requests", "0", "--max-batch-age-secs", "0.1", "--commit-interval-secs", "0.1", "--sink", "null", "--tables-root", &root, "--new-tables", "--wal-dir",
            wal.to_str().unwrap(), "--wal-stop-at-damage",
        ];
        let asked = Asked::parse_from(flags);
        let metrics = Arc::new(Metrics::default());
        let (engine, tables, mut shards) = begin(&asked.serve, &metrics).unwrap();
        let (tables, shard) = (tables.unwrap(), shards.remove(0));
        passes_over(&tables);
        // A server that waits for the catalog, and meanwhile the logs of
        // two tables come to be there, each with a request in its middle
        // that is none any more.
        CATALOG_UNREACHED_AT.lock().unwrap().push(wal.clone());
        let began = Instant::now();
        let mut unready = Unready::default();
        let (ready, say) = tables.ready_at(&mut unready, began);
        assert!(!ready && say.as_deref().is_some_and(|say| say.contains("the catalog was made to be away")), "{say:?}");
        let file = |table: &str| wal.join("tables").join(table).join("shard-00").join("0000000000001-00000000.wal");
        let frames = [crate::wal::frame_of(&logs(3), Encoding::Identity, None), crate::wal::frame_of(&logs(5), Encoding::Identity, None), crate::wal::frame_of(&logs(7), Encoding::Identity, None)];
        let mut damaged = frames.concat();
        damaged[frames[0].len() + frames[1].len() - 1] ^= 0x20;
        for table in ["acme.a", "acme.b"] {
            std::fs::create_dir_all(file(table).parent().unwrap()).unwrap();
            std::fs::write(file(table), &damaged).unwrap();
        }
        let said = || -> Vec<String> { SAID_OF_UNOPENED.lock().unwrap().iter().filter(|(log, _)| log == &wal).map(|(_, line)| line.clone()).collect() };
        assert!(said().is_empty());
        // The catalog answers, and one look tries both: told to stop at
        // damage the server opens neither. The line of why it is not
        // ready names one table, the first by its name.
        CATALOG_UNREACHED_AT.lock().unwrap().retain(|log| log != &wal);
        let (ready, say) = tables.ready_at(&mut unready, began + Duration::from_secs(1));
        let say = say.expect("a reason that is not the one last said");
        let damage_in = |table: &str| format!("the log is damaged in {}", file(table).display());
        assert!(!ready && say.contains("opening the table acme.a") && say.contains(&damage_in("acme.a")) && !say.contains(&damage_in("acme.b")), "{say}");
        // And each of the two was said in a line of its own, with its
        // file: the second too, of which that line says nothing, and a
        // request for which is told that the server's log says where.
        let lines = said();
        assert_eq!(lines.len(), 2, "{lines:?}");
        for (line, table) in lines.iter().zip(["acme.a", "acme.b"]) {
            assert!(line.starts_with(&format!("the table {table} has rows left in the log and could not be opened: ")) && line.contains(&damage_in(table)), "{line}");
        }
        assert_eq!(give(&shard, &[(Some("acme.b"), 2)]), vec![Err(StatusCode::SERVICE_UNAVAILABLE)]);
        // When a table first fails, and not at every look: the two are
        // tried again once their wait is over, fail as before, and are
        // not said again.
        let failures = || tables.unopened.lock().unwrap().get("acme.b").map(|before| before.failures);
        assert_eq!(failures(), Some(1));
        let later = Instant::now() + Duration::from_secs(1);
        assert!(tables.reopen_by(false, &|| later).is_err());
        assert_eq!((failures(), said().len()), (Some(2), 2));
        drop(shard);
        tables.shutdown().unwrap();
        engine.shutdown().unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn one_reason_is_said_and_kept_to_a_size_however_much_a_failure_says() {
        use clap::Parser;
        let long = format!("the store said:\n {}", "\u{20ac}".repeat(1 << 18));
        // One reason is told from another by what is kept of it, and not
        // by how much was cut: two failures alike in what is kept, of two
        // lengths, are one reason, said once.
        let (one, other) = (reason(&anyhow::anyhow!("{long}, as the store's request 1 was told")), reason(&anyhow::anyhow!("{long}{long}, and more than that")));
        assert!(one == other, "two reasons of {} and {} bytes", one.len(), other.len());
        let now = Instant::now();
        let mut unready = Unready::default();
        assert!(unready.says(&one, now));
        assert!(!unready.says(&other, now + Duration::from_secs(5)));
        // What is kept is what a failure says, cut where a character
        // ends, with a word that it was cut: within the size, so that
        // what was cut is not cut again; on one line; and in no more
        // memory than it is long.
        let kept = reason(&anyhow::anyhow!("{long}"));
        assert!(kept == one && kept.len() <= REASON_MOST && kept.len() > REASON_MOST - 8 && kept.capacity() <= REASON_MOST, "{} {}", kept.len(), kept.capacity());
        assert!(kept.starts_with("the store said:  \u{20ac}\u{20ac}") && kept.ends_with(CUT) && !kept.contains('\n'), "{}", kept.len());
        assert_eq!(reason(&anyhow::anyhow!("{kept}")), kept);
        let short = reason(&anyhow::anyhow!("short,\r\nof two lines"));
        assert_eq!((short.as_str(), short.capacity()), ("short,  of two lines", 20));
        // The two separators of lines that are no control characters are
        // spaces as those are.
        assert_eq!(reason(&anyhow::anyhow!("a\u{2028}b\u{2029}c\u{85}d")), "a b c d");
        // Words held already are given back as they are, and only where
        // no words were put over them: those are not dropped.
        let over = anyhow::Error::new(Held("held words".to_string()));
        assert_eq!(reason(&over), "held words");
        assert_eq!(reason(&over.context("words over them")), "words over them: held words");
        // What a start says where the catalog is away is held the same.
        let away = away_at_start(&anyhow::anyhow!("{long}"));
        assert!(away.starts_with("the catalog is away") && away.ends_with(&kept) && !away.contains('\n'), "{}", away.len());
        // And through a look and a pass: a table whose opening fails and
        // says a MiB of why.
        let dir = scratch("reason-to-a-size");
        let (root, wal) = (format!("file://{}", dir.join("root").display()), dir.join("wal"));
        let flags = [
            "serve", "--ingest-threads", "1", "--workers", "2", "--remember-requests", "0", "--max-batch-age-secs", "0.1", "--commit-interval-secs", "0.1", "--sink", "null", "--tables-root", &root, "--new-tables", "--wal-dir",
            wal.to_str().unwrap(),
        ];
        let asked = Asked::parse_from(flags);
        let metrics = Arc::new(Metrics::default());
        let (engine, tables, shards) = begin(&asked.serve, &metrics).unwrap();
        let tables = tables.unwrap();
        passes_over(&tables);
        let file = wal.join("tables").join("acme.a").join("shard-00").join("0000000000001-00000000.wal");
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(&file, crate::wal::frame_of(&logs(3), Encoding::Identity, None)).unwrap();
        OPENING_FAILS_FOR.lock().unwrap().push((wal.clone(), "acme.a".to_string()));
        OPENING_FAILS_AT_LENGTH.lock().unwrap().push((wal.clone(), 1 << 20));
        let mut unready = Unready::default();
        let (ready, say) = tables.ready_at(&mut unready, now);
        let say = say.expect("why it is not ready");
        // What is kept of the table's failure: within the size (its
        // memory is what a reason is made in, above), and said of the
        // table in a line of its own.
        let (kept, left_alone_until) = {
            let unopened = tables.unopened.lock().unwrap();
            let before = unopened.get("acme.a").expect("a table that was not opened");
            assert!(before.told.as_deref() == Some(before.said.as_str()) && before.said.len() <= REASON_MOST && before.said.ends_with(CUT), "{}", before.said.len());
            (before.said.clone(), before.not_before)
        };
        let lines: Vec<String> = SAID_OF_UNOPENED.lock().unwrap().iter().filter(|(log, _)| log == &wal).map(|(_, line)| line.clone()).collect();
        assert!(lines.len() == 1 && lines[0].ends_with(&kept), "{} lines", lines.len());
        // The line of why the server is not ready says that under the
        // words that say which table: cut once, and not again for them.
        assert!(!ready && say.starts_with("not ready") && say.contains("opening the table acme.a: the opening of the table acme.a was made to fail and says so at length") && say.ends_with(&kept) && say.len() <= REASON_MOST + 128, "{}", say.len());
        assert!(unready.said.as_ref().is_some_and(|(said, _)| said.ends_with(&kept) && said.len() <= REASON_MOST + 64));
        // So where the table is left alone, and the look gives back what
        // is kept under more words.
        let at = left_alone_until - Duration::from_millis(1);
        let again = reason(&tables.reopen_by(false, &|| at).err().expect("a table that is left alone"));
        assert!(again.starts_with("the table acme.a could not be opened, and is left alone") && again.ends_with(&kept) && again.matches(CUT).count() == 1, "{}", again.len());
        OPENING_FAILS_FOR.lock().unwrap().retain(|(log, _)| log != &wal);
        OPENING_FAILS_AT_LENGTH.lock().unwrap().retain(|(log, _)| log != &wal);
        drop(shards);
        tables.shutdown().unwrap();
        engine.shutdown().unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_directory_of_the_log_that_cannot_be_listed_is_not_one_that_holds_nothing() {
        use clap::Parser;
        use std::os::unix::fs::PermissionsExt;
        let dir = scratch("log-not-listed");
        let (root, wal) = (format!("file://{}", dir.join("root").display()), dir.join("wal"));
        let flags = [
            "serve", "--ingest-threads", "1", "--workers", "2", "--remember-requests", "0", "--max-batch-age-secs", "0.1", "--commit-interval-secs", "0.1", "--sink", "null", "--tables-root", &root, "--new-tables", "--wal-dir",
            wal.to_str().unwrap(),
        ];
        let asked = Asked::parse_from(flags);
        let metrics = Arc::new(Metrics::default());
        let (engine, tables, shards) = begin(&asked.serve, &metrics).unwrap();
        let tables = tables.unwrap();
        passes_over(&tables);
        // The log of a table whose opening fails, so that the looks know
        // something of it.
        let (all, its) = (wal.join("tables"), wal.join("tables").join("acme.b"));
        let file = its.join("shard-00").join("0000000000001-00000000.wal");
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(&file, crate::wal::frame_of(&logs(3), Encoding::Identity, None)).unwrap();
        OPENING_FAILS_FOR.lock().unwrap().push((wal.clone(), "acme.b".to_string()));
        let now = std::cell::Cell::new(Instant::now());
        let look = || tables.reopen_by(false, &|| now.get());
        let before = || tables.unopened.lock().unwrap().get("acme.b").map(|before| (before.failures, before.own));
        assert!(look().is_err());
        assert_eq!(before(), Some((1, true)));
        // A file where the directory of the tables' logs was: it cannot
        // be listed, which is not that it holds nothing. The look fails
        // and says which directory and why, a server that looks so is not
        // ready, and nothing is forgotten of the table.
        let aside = dir.join("aside");
        std::fs::rename(&all, &aside).unwrap();
        std::fs::write(&all, b"no directory").unwrap();
        let err = format!("{:#}", look().err().expect("a directory that cannot be listed"));
        assert!(err.contains(&format!("the directory {} of the tables' logs could not be listed", all.display())), "{err}");
        assert_eq!(before(), Some((1, true)));
        let mut unready = Unready::default();
        let (ready, say) = tables.ready_at(&mut unready, now.get());
        assert!(!ready && say.is_some_and(|say| say.starts_with("not ready") && say.contains("of the tables' logs could not be listed")));
        std::fs::remove_file(&all).unwrap();
        std::fs::rename(&aside, &all).unwrap();
        // The table's own directory cannot be listed, and then can be and
        // what is in it cannot be looked at: each a failure of the table
        // that is not its own (its wait does not grow), said by the look,
        // and the table is not forgotten as one whose log is gone.
        // Whoever may list everything, as root may, cannot be shown it.
        for (mode, what) in [(0o000, format!("the directory {} of the log could not be listed", its.display())), (0o400, format!("{} in the log could not be looked at", its.join("shard-00").display()))] {
            std::fs::set_permissions(&its, std::fs::Permissions::from_mode(mode)).unwrap();
            if std::fs::metadata(its.join("shard-00")).is_err() {
                for _ in 0..3 {
                    now.set(now.get() + AFTER_UNOPENED_MOST);
                    let err = format!("{:#}", look().err().expect("a table whose directory cannot be listed"));
                    assert!(err.contains("opening the table acme.b") && err.contains(&what), "{err}");
                    assert_eq!(before(), Some((1, false)));
                }
                let (ready, say) = tables.ready_at(&mut unready, now.get());
                assert!(!ready && say.is_some_and(|say| say.contains("opening the table acme.b") && say.contains(&what)));
            } else {
                eprintln!("skipped: whoever runs this may list every directory, so a table's directory at mode {mode:o} is none that cannot be listed");
            }
        }
        std::fs::set_permissions(&its, std::fs::Permissions::from_mode(0o755)).unwrap();
        // It can be listed again, and its opening fails no longer: the
        // next look opens it.
        OPENING_FAILS_FOR.lock().unwrap().retain(|(log, _)| log != &wal);
        now.set(now.get() + AFTER_UNOPENED_MOST);
        look().unwrap();
        assert_eq!((tables.open.blocking_lock().len(), metrics.records_in.load(Relaxed), before()), (1, 3, None));
        drop(shards);
        tables.shutdown().unwrap();
        engine.shutdown().unwrap();
        // And a start that cannot list the directory of the tables' logs
        // ends there: it does not begin as if no table had a log.
        let _ = std::fs::remove_dir_all(&all);
        std::fs::write(&all, b"no directory").unwrap();
        let err = format!("{:#}", begin(&asked.serve, &metrics).err().expect("a start that cannot list the tables' logs"));
        assert!(err.contains(&format!("the directory {} of the tables' logs could not be listed", all.display())), "{err}");
        // So does one that cannot list a single table's directory,
        // whatever else it finds: with the catalog away for a table
        // earlier by its name, for which alone a start begins and opens
        // the tables later, it ends at the table it could not look for.
        std::fs::remove_file(&all).unwrap();
        let away = "acme.a_away_where_another_is_not_listed";
        for table in [away, "acme.b"] {
            let file = all.join(table).join("shard-00").join("0000000000001-00000000.wal");
            std::fs::create_dir_all(file.parent().unwrap()).unwrap();
            std::fs::write(&file, crate::wal::frame_of(&logs(3), Encoding::Identity, None)).unwrap();
        }
        CATALOG_AWAY_FOR.lock().unwrap().push(away.to_string());
        std::fs::set_permissions(&its, std::fs::Permissions::from_mode(0o000)).unwrap();
        let ended = match std::fs::metadata(its.join("shard-00")) {
            Err(_) => Some(match begin(&asked.serve, &metrics) {
                Ok(began) => {
                    std::mem::forget(began);
                    Ok(())
                }
                Err(err) => Err(format!("{err:#}")),
            }),
            Ok(_) => {
                eprintln!("skipped: whoever runs this may list every directory, so a start is not shown a table's directory that cannot be listed");
                None
            }
        };
        std::fs::set_permissions(&its, std::fs::Permissions::from_mode(0o755)).unwrap();
        CATALOG_AWAY_FOR.lock().unwrap().retain(|table| table != away);
        if let Some(ended) = ended {
            let err = ended.expect_err("a start that cannot list a table's log");
            assert!(err.contains("opening the table acme.b") && err.contains(&format!("the directory {} of the log could not be listed", its.display())), "{err}");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Whether whoever runs the tests may list a directory that nobody
    /// is let into, as root may: no directory can be made one that
    /// cannot be listed then, and what is asked of one is skipped, and
    /// says so.
    fn lists_what_nobody_may(dir: &std::path::Path) -> bool {
        use std::os::unix::fs::PermissionsExt;
        let closed = dir.join("closed-to-all");
        std::fs::create_dir_all(&closed).unwrap();
        std::fs::set_permissions(&closed, std::fs::Permissions::from_mode(0o000)).unwrap();
        let listed = std::fs::read_dir(&closed).is_ok();
        std::fs::set_permissions(&closed, std::fs::Permissions::from_mode(0o755)).unwrap();
        std::fs::remove_dir(&closed).unwrap();
        listed
    }

    #[test]
    fn beside_tables_whose_directories_cannot_be_listed_the_others_are_opened_and_the_look_says_how_many() {
        use clap::Parser;
        use std::os::unix::fs::PermissionsExt;
        let dir = scratch("log-not-listed-beside");
        let (root, wal) = (format!("file://{}", dir.join("root").display()), dir.join("wal"));
        let flags = [
            "serve", "--ingest-threads", "1", "--workers", "2", "--remember-requests", "0", "--max-batch-age-secs", "0.1", "--commit-interval-secs", "0.1", "--sink", "null", "--tables-root", &root, "--new-tables", "--wal-dir",
            wal.to_str().unwrap(),
        ];
        let asked = Asked::parse_from(flags);
        let metrics = Arc::new(Metrics::default());
        let (engine, tables, shards) = begin(&asked.serve, &metrics).unwrap();
        let tables = tables.unwrap();
        passes_over(&tables);
        if lists_what_nobody_may(&dir) {
            eprintln!("skipped: whoever runs this may list every directory, so no table's directory is one that cannot be listed");
            drop(shards);
            tables.shutdown().unwrap();
            engine.shutdown().unwrap();
            let _ = std::fs::remove_dir_all(&dir);
            return;
        }
        // Four tables with three rows each in their logs, and the
        // directories of three of them cannot be listed.
        let all = wal.join("tables");
        let its = |table: &str| all.join(format!("acme.{table}"));
        let mode = |at: &std::path::Path, mode: u32| std::fs::set_permissions(at, std::fs::Permissions::from_mode(mode)).unwrap();
        for table in ["beside_a", "beside_b", "beside_c", "beside_open"] {
            let file = its(table).join("shard-00").join("0000000000001-00000000.wal");
            std::fs::create_dir_all(file.parent().unwrap()).unwrap();
            std::fs::write(&file, crate::wal::frame_of(&logs(3), Encoding::Identity, None)).unwrap();
        }
        for table in ["beside_a", "beside_b", "beside_c"] {
            mode(&its(table), 0o000);
        }
        let now = std::cell::Cell::new(Instant::now());
        let look = || tables.reopen_by(false, &|| now.get()).map_err(|err| format!("{err:#}"));
        let open = || {
            let mut open: Vec<String> = tables.open.blocking_lock().keys().cloned().collect();
            open.sort();
            (open, metrics.records_in.load(Relaxed))
        };
        let before = |table: &str| tables.unopened.lock().unwrap().get(table).map(|before| (before.failures, before.own));
        // The look names the first by its name and says how many more
        // there are, which have no line of their own. And it opens the
        // table beside them: it does not end at one it could not list.
        let err = look().expect_err("three tables whose directories cannot be listed");
        assert!(err.contains("opening the table acme.beside_a") && err.contains(&format!("the directory {} of the log could not be listed", its("beside_a").display())), "{err}");
        assert!(err.ends_with("; and the directories of 2 other tables' logs could not be listed"), "{err}");
        assert_eq!(open(), (vec!["acme.beside_open".to_string()], 3));
        let mut unready = Unready::default();
        let (ready, say) = tables.ready_at(&mut unready, now.get());
        assert!(!ready && say.is_some_and(|say| say.starts_with("not ready") && say.contains("the directories of 2 other tables' logs could not be listed")));
        // Before the wait of any of them is over the next look lists
        // again: it finds the second listed, and of the first a directory
        // further in that cannot be, which it names. The second is left
        // alone for the rest of its wait, as a table is that was not
        // opened.
        mode(&its("beside_b"), 0o755);
        mode(&its("beside_a"), 0o755);
        mode(&its("beside_a").join("shard-00"), 0o000);
        let further_in = format!("the directory {} of the log could not be listed", its("beside_a").join("shard-00").display());
        let err = look().expect_err("two tables whose directories cannot be listed");
        assert!(err.contains("opening the table acme.beside_a") && err.contains(&further_in), "{err}");
        assert!(err.ends_with("; and the directory of 1 other table's log could not be listed"), "{err}");
        assert_eq!(open(), (vec!["acme.beside_open".to_string()], 3));
        // Its wait over, the second is opened beside the two.
        now.set(now.get() + AFTER_UNOPENED_MOST);
        let err = look().expect_err("two tables whose directories cannot be listed");
        assert!(err.contains(&further_in) && err.ends_with("; and the directory of 1 other table's log could not be listed"), "{err}");
        assert_eq!(open(), (vec!["acme.beside_b".to_string(), "acme.beside_open".to_string()], 6));
        assert_eq!((before("acme.beside_a"), before("acme.beside_c")), (Some((0, false)), Some((0, false))));
        // And all of them, once they can be listed.
        mode(&its("beside_a").join("shard-00"), 0o755);
        mode(&its("beside_c"), 0o755);
        now.set(now.get() + AFTER_UNOPENED_MOST);
        look().unwrap();
        assert_eq!((open().0.len(), open().1, tables.unopened.lock().unwrap().len()), (4, 12, 0));
        drop(shards);
        tables.shutdown().unwrap();
        engine.shutdown().unwrap();
        // A start ends at the first, and says how many more as well.
        for table in ["beside_a", "beside_b"] {
            std::fs::create_dir_all(its(table)).unwrap();
            mode(&its(table), 0o000);
        }
        let ended = match begin(&asked.serve, &metrics) {
            Ok(began) => {
                std::mem::forget(began);
                Ok(())
            }
            Err(err) => Err(format!("{err:#}")),
        };
        for table in ["beside_a", "beside_b"] {
            mode(&its(table), 0o755);
        }
        let err = ended.expect_err("a start that cannot list the logs of two tables");
        assert!(err.contains("opening the table acme.beside_a") && err.contains(&format!("the directory {} of the log could not be listed", its("beside_a").display())), "{err}");
        assert!(err.ends_with("; and the directory of 1 other table's log could not be listed"), "{err}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_file_among_the_tables_logs_is_no_table_and_ends_no_start() {
        use clap::Parser;
        let dir = scratch("file-among-logs");
        let (root, wal) = (format!("file://{}", dir.join("root").display()), dir.join("wal"));
        let flags = [
            "serve", "--ingest-threads", "1", "--workers", "2", "--remember-requests", "0", "--max-batch-age-secs", "0.1", "--commit-interval-secs", "0.1", "--sink", "null", "--tables-root", &root, "--new-tables", "--wal-dir",
            wal.to_str().unwrap(),
        ];
        let asked = Asked::parse_from(flags);
        let metrics = Arc::new(Metrics::default());
        // The log of one table, and beside it under `tables` a file with
        // a table's name and one with none: neither is a directory, so
        // neither can be listed, and neither is a table whose log could
        // not be looked for.
        let all = wal.join("tables");
        let file = all.join("acme.beside_a_file").join("shard-00").join("0000000000001-00000000.wal");
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(&file, crate::wal::frame_of(&logs(3), Encoding::Identity, None)).unwrap();
        std::fs::write(all.join("acme.a_file"), b"no directory").unwrap();
        std::fs::write(all.join("notes"), b"no table's name").unwrap();
        let (engine, tables, shards) = begin(&asked.serve, &metrics).unwrap();
        let tables = tables.unwrap();
        passes_over(&tables);
        assert_eq!((tables.open.blocking_lock().len(), metrics.records_in.load(Relaxed)), (1, 3));
        // Nor is it one to a look later than the start.
        tables.reopen_by(false, &Instant::now).unwrap();
        assert!(tables.unopened.lock().unwrap().is_empty());
        drop(shards);
        tables.shutdown().unwrap();
        engine.shutdown().unwrap();
        assert!(all.join("acme.a_file").is_file() && all.join("notes").is_file());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_kind_that_cannot_be_read_is_not_taken_for_the_servers_own() {
        use crate::batch::Shape;
        use clap::Parser;
        let dir = scratch("log-kind-not-read");
        let (root, wal) = (format!("file://{}", dir.join("root").display()), dir.join("wal"));
        // A server whose own kind is logs.
        let flags = [
            "serve", "--ingest-threads", "1", "--workers", "2", "--remember-requests", "0", "--max-batch-age-secs", "0.1", "--commit-interval-secs", "0.1", "--sink", "null", "--tables-root", &root, "--new-tables", "--wal-dir",
            wal.to_str().unwrap(),
        ];
        let asked = Asked::parse_from(flags);
        let metrics = Arc::new(Metrics::default());
        let its = wal.join("tables").join("acme.spans_unread");
        let (file, kind, table) = (its.join("shard-00").join("0000000000001-00000000.wal"), its.join(LOG_KIND_FILE), dir.join("root/acme/spans_unread"));
        let no_text: [u8; 3] = [0xff, 0xfe, 0xfd];
        let run = || -> Result<(), String> {
            let (engine, tables, shards) = begin(&asked.serve, &metrics).map_err(|err| format!("{err:#}"))?;
            let tables = tables.unwrap();
            passes_over(&tables);
            drop(shards);
            tables.shutdown().unwrap();
            engine.shutdown().unwrap();
            Ok(())
        };
        // Three spans acknowledged for a table that nobody has made, in
        // its log and in no commit; and what says that the log is one of
        // spans cannot be read. A start that took the server's own kind
        // for it would make the table for logs and read the spans into
        // it as logs.
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(&file, crate::wal::frame_of(&spans(3), Encoding::Identity, None)).unwrap();
        std::fs::write(&kind, no_text).unwrap();
        match run() {
            Err(err) => assert!(err.contains("opening the table acme.spans_unread") && err.contains(&format!("the kind of telemetry in the log could not be read from {}", kind.display())), "{err:?}"),
            Ok(()) => panic!(
                "a start took the server's own kind for a log whose kind it could not read: the table is made for {:?} and has {:?} rows, read as logs, where 3 spans were given; the file of the log is {}",
                made_at(&table).shape,
                rows_of(&table, Shape::Otel),
                if file.exists() { "there" } else { "gone" }
            ),
        }
        assert_eq!((std::fs::read(&kind).unwrap(), file.exists()), (no_text.to_vec(), true));
        // The same for one that reads and names no kind.
        std::fs::write(&kind, b"spans").unwrap();
        match run() {
            Err(err) => assert!(err.contains("opening the table acme.spans_unread") && err.contains(&format!("{} names no kind of telemetry in the 5 bytes it holds", kind.display())), "{err:?}"),
            Ok(()) => panic!("a start took the server's own kind for a log whose kind names none: the table is made for {:?} and has {:?} rows, read as logs, where 3 spans were given", made_at(&table).shape, rows_of(&table, Shape::Otel)),
        }
        assert!(file.exists());
        // With the kind as it was, the table is made for spans, and has
        // its three.
        std::fs::write(&kind, b"traces").unwrap();
        run().unwrap();
        assert_eq!((made_at(&table).shape, rows_of(&table, Shape::Traces), file.exists()), (Shape::Traces, Some(3), false));
        // A table that is made says what it is: what its log says of its
        // kind is not wanted, a file that cannot be read keeps no start
        // from beginning, and the log is told its kind again.
        std::fs::write(its.join("shard-00").join("0000000000001-00000001.wal"), crate::wal::frame_of(&spans(2), Encoding::Identity, None)).unwrap();
        std::fs::write(&kind, no_text).unwrap();
        run().unwrap();
        assert_eq!((rows_of(&table, Shape::Traces), std::fs::read(&kind).unwrap()), (Some(5), b"traces".to_vec()));
        // And a log that does not say is one of the server's own kind, as
        // it was.
        let own = wal.join("tables").join("acme.says_no_kind").join("shard-00").join("0000000000001-00000000.wal");
        std::fs::create_dir_all(own.parent().unwrap()).unwrap();
        std::fs::write(&own, crate::wal::frame_of(&logs(3), Encoding::Identity, None)).unwrap();
        run().unwrap();
        assert_eq!((made_at(&dir.join("root/acme/says_no_kind")).shape, rows_at(&dir.join("root/acme/says_no_kind"))), (Shape::Otel, Some(3)));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// The request's door to a table that nobody has made: the rows in
    /// its log say what it is made as, and not the kind of the request
    /// that names it first. [`Tables::start`] is what a request's opening
    /// runs ([`Tables::opened`]); the look runs it too, as a request of
    /// the server's own kind would.
    #[test]
    fn the_rows_in_its_log_and_no_request_say_what_a_table_nobody_made_is_whose_kind_cannot_be_read_or_is_anothers() {
        use crate::batch::Shape;
        use clap::Parser;
        use std::os::unix::fs::PermissionsExt;
        let dir = scratch("log-kind-by-a-request");
        let (root, wal) = (format!("file://{}", dir.join("root").display()), dir.join("wal"));
        // A server whose own kind is logs, which runs and has looked.
        // What is put into the log from here on is found by a request,
        // as the log of a table is that a look could not open, or has
        // not come to in a server that started with the catalog away.
        let flags = [
            "serve", "--ingest-threads", "1", "--workers", "2", "--remember-requests", "0", "--max-batch-age-secs", "0.1", "--commit-interval-secs", "0.1", "--sink", "null", "--tables-root", &root, "--new-tables", "--wal-dir",
            wal.to_str().unwrap(),
        ];
        let asked = Asked::parse_from(flags);
        let metrics = Arc::new(Metrics::default());
        let (engine, tables, shards) = begin(&asked.serve, &metrics).unwrap();
        let tables = tables.unwrap();
        passes_over(&tables);
        let log_of = |table: &str| wal.join("tables").join(table);
        let made_in = |table: &str| dir.join("root").join(table.replace('.', "/"));
        let says = |table: &str| String::from_utf8_lossy(&std::fs::read(log_of(table).join(LOG_KIND_FILE)).unwrap()).into_owned();
        let there = |file: &std::path::Path| if file.exists() { "there" } else { "gone" };
        // Three spans acknowledged for a table that nobody has made, in
        // its log and in no commit.
        let spans_left = |table: &str| {
            let file = log_of(table).join("shard-00").join("0000000000001-00000000.wal");
            std::fs::create_dir_all(file.parent().unwrap()).unwrap();
            std::fs::write(&file, crate::wal::frame_of(&spans(3), Encoding::Identity, None)).unwrap();
            file
        };
        // What the first request that names `table` does, a request of
        // `signal`.
        let open = |table: &str, signal: Signal| tables.start(&TableName::parse(table).unwrap(), signal).map_err(|err| format!("{err:#}"));
        let no_text: [u8; 3] = [0xff, 0xfe, 0xfd];

        // A request of logs names a table whose log holds spans and says
        // so. The table is made for spans and has the three as they were
        // sent; what the request is answered goes by the shape the table
        // is open in, which is that of another kind than the request's.
        let name = "acme.asked_as_logs";
        let file = spans_left(name);
        std::fs::write(log_of(name).join(LOG_KIND_FILE), b"traces").unwrap();
        let table = open(name, Signal::Logs).unwrap();
        let as_spans = table.shape == Shape::Traces;
        tables.close(name, &table);
        let made = made_at(&made_in(name)).shape;
        assert!(
            as_spans && made == Shape::Traces,
            "a request of logs said what a table nobody had made is, whose log holds spans: it is made for {made:?} and has {:?} rows, read as logs, where 3 spans were given; its log now says {:?}, and the file of the log is {}",
            rows_of(&made_in(name), Shape::Otel),
            says(name),
            there(&file)
        );
        assert_eq!((rows_of(&made_in(name), Shape::Traces), says(name), file.exists()), (Some(3), "traces".to_string(), false));

        // The kind of the log cannot be read, or names none: no request
        // says it in its place, of whichever kind, and nothing is written
        // over what the file holds.
        let name = "acme.kind_not_read";
        let (file, kind) = (spans_left(name), log_of(name).join(LOG_KIND_FILE));
        for (held, said) in [(&no_text[..], "the kind of telemetry in the log could not be read from"), (&b"spans"[..], "names no kind of telemetry in the 5 bytes it holds")] {
            std::fs::write(&kind, held).unwrap();
            for signal in [Signal::Logs, Signal::Traces] {
                match open(name, signal) {
                    Err(err) => assert!(err.contains(said) && err.contains(&kind.display().to_string()), "{err:?}"),
                    Ok(table) => {
                        let opened_as = format!("{:?}", table.shape);
                        tables.close(name, &table);
                        panic!("a request said what a table nobody had made is, the kind of whose log cannot be read: it was opened as {opened_as}; its log now says {:?}, and the file of the log is {}", says(name), there(&file));
                    }
                }
                assert_eq!((std::fs::read(&kind).unwrap(), file.exists()), (held.to_vec(), true));
            }
        }

        // A log without a segment holds no row: the request says what
        // the table is, as before, and the log is told that kind,
        // whatever its file held.
        for (name, held) in [("acme.empty_unread", &no_text[..]), ("acme.empty_other", &b"traces"[..])] {
            std::fs::create_dir_all(log_of(name)).unwrap();
            std::fs::write(log_of(name).join(LOG_KIND_FILE), held).unwrap();
            let table = open(name, Signal::Logs).unwrap_or_else(|err| panic!("a log without a segment was asked its kind, which only rows in it make wanted: {err}"));
            let as_logs = table.shape == Shape::Otel;
            tables.close(name, &table);
            assert!(as_logs && says(name) == "logs", "a log without a segment said what its table is: opened for logs {as_logs}, and the log now says {:?}", says(name));
            // And the table is made by its opening, before a row is in
            // its log: a first request and a stop leave a made table,
            // which says what it is at the next start.
            assert_eq!(made_at(&made_in(name)).shape, Shape::Otel);
        }

        // A log that holds spans and does not say what it holds: the
        // door that is left. The kind of whoever opens the table is
        // taken, as before logs said their kind. Held as what the server
        // does today, and not as what is wanted.
        let name = "acme.kind_unsaid";
        let file = spans_left(name);
        let table = open(name, Signal::Logs).unwrap();
        let as_logs = table.shape == Shape::Otel;
        tables.close(name, &table);
        assert_eq!((as_logs, rows_of(&made_in(name), Shape::Otel), says(name), file.exists()), (true, Some(3), "logs".to_string(), false));

        // A log whose directory cannot be listed is not one without a
        // segment: the request does not say what the table is then
        // either, and what the log says is not written over. This part
        // is skipped, and says so, where whoever runs the tests may list
        // any directory, as root may: nothing of it is held there.
        let name = "acme.not_listed";
        let (file, kind) = (spans_left(name), log_of(name).join(LOG_KIND_FILE));
        let shard = file.parent().unwrap().to_path_buf();
        std::fs::write(&kind, b"traces").unwrap();
        if lists_what_nobody_may(&dir) {
            println!("skipped: whoever runs the tests may list every directory, so that no log can be made one that a request cannot list");
        } else {
            std::fs::set_permissions(&shard, std::fs::Permissions::from_mode(0o000)).unwrap();
            let ended = open(name, Signal::Logs).map(|table| tables.close(name, &table));
            std::fs::set_permissions(&shard, std::fs::Permissions::from_mode(0o755)).unwrap();
            let err = ended.expect_err("a request that cannot list the log of the table it names");
            assert!(err.contains(&format!("the directory {} of the log could not be listed", shard.display())), "{err}");
            assert_eq!((says(name), file.exists()), ("traces".to_string(), true), "a request that could not list a log took it for one without a segment, and told it the request's kind");
        }

        // Whether the table is made cannot be asked, where its metadata
        // does not read: the opening ends at that, and is not gone on
        // with as for a table that nobody has made.
        let name = "acme.not_asked";
        let (file, kind) = (spans_left(name), log_of(name).join(LOG_KIND_FILE));
        std::fs::write(&kind, no_text).unwrap();
        std::fs::create_dir_all(made_in(name).join("metadata")).unwrap();
        std::fs::write(made_in(name).join("metadata").join("v1.metadata.json"), b"no metadata").unwrap();
        match open(name, Signal::Logs) {
            Err(err) => assert!(!err.contains("the kind of telemetry in the log could not be read"), "a table of which it could not be asked whether it is made was taken for one that nobody has made: {err:?}"),
            Ok(table) => {
                tables.close(name, &table);
                panic!("a table was opened of which it could not be asked whether it is made");
            }
        }
        assert_eq!((std::fs::read(&kind).unwrap(), file.exists()), (no_text.to_vec(), true));

        drop(shards);
        tables.shutdown().unwrap();
        engine.shutdown().unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// The same by the request's own road, from the thread that takes a
    /// request to the opening of the table it names: what the sender is
    /// answered. A request of another kind than the rows in the log of a
    /// table that is not made is refused as one of the wrong kind for the
    /// table (400); where the kind of the log cannot be read the sender is
    /// told to send again (503), and each request that names the table
    /// opens it again, with a line of the server's that these tests do
    /// not hold, as they do not read what a server says.
    #[test]
    fn what_a_request_is_answered_goes_by_the_log_of_a_table_that_is_not_made() {
        use crate::batch::Shape;
        let dir = scratch("log-kind-on-the-road");
        let (root, wal) = (format!("file://{}", dir.join("root").display()), dir.join("wal"));
        let (_metrics, engine, tables, shard) = begun(&["--sink", "null", "--tables-root", &root, "--new-tables", "--wal-dir", wal.to_str().unwrap()]);
        let tables = tables.unwrap();
        passes_over(&tables);
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let log_of = |table: &str| wal.join("tables").join(table);
        let made_in = |table: &str| dir.join("root").join(table.replace('.', "/"));
        let spans_left = |table: &str| {
            let file = log_of(table).join("shard-00").join("0000000000001-00000000.wal");
            std::fs::create_dir_all(file.parent().unwrap()).unwrap();
            std::fs::write(&file, crate::wal::frame_of(&spans(3), Encoding::Identity, None)).unwrap();
        };
        // What a request of one row that names `table` is answered, sent
        // as `signal`: nothing, or the status it is refused with.
        let sent = |table: &str, signal: Signal| {
            let header = HeaderValue::from_str(table).unwrap();
            let body = if signal == Signal::Traces { spans(1) } else { logs(1) };
            let to = Addressed { signal, table: Some(&header), workspace: None, untold: None, key: None };
            let answer = rt.block_on(async {
                let answer = tokio::time::timeout(Duration::from_secs(30), take(&shard, to, body.clone(), Encoding::Identity, body)).await.expect("an answer");
                shard.seal_now().await;
                answer
            });
            answer.map(|_| ()).map_err(|Refusal(status, _)| status)
        };
        // The log holds spans and says so: a request of logs is one of
        // the wrong kind for the table, which is made for spans by that
        // very request, and a request of spans is taken.
        spans_left("acme.road_spans");
        std::fs::write(log_of("acme.road_spans").join(LOG_KIND_FILE), b"traces").unwrap();
        assert_eq!(sent("acme.road_spans", Signal::Logs), Err(StatusCode::BAD_REQUEST));
        assert_eq!(made_at(&made_in("acme.road_spans")).shape, Shape::Traces);
        assert_eq!(sent("acme.road_spans", Signal::Traces), Ok(()));
        // The kind of the log cannot be read: the sender is told to send
        // again, each time, whichever kind it sends. No request is
        // answered from what an earlier one found: once the file reads,
        // the next request opens the table.
        spans_left("acme.road_unread");
        let kind = log_of("acme.road_unread").join(LOG_KIND_FILE);
        std::fs::write(&kind, [0xff, 0xfe, 0xfd]).unwrap();
        for signal in [Signal::Traces, Signal::Logs, Signal::Traces] {
            assert_eq!(sent("acme.road_unread", signal), Err(StatusCode::SERVICE_UNAVAILABLE));
            assert_eq!(std::fs::read(&kind).unwrap(), [0xff, 0xfe, 0xfd]);
        }
        std::fs::write(&kind, b"traces").unwrap();
        assert_eq!(sent("acme.road_unread", Signal::Traces), Ok(()));
        // The log holds spans and does not say: the door that is left.
        // The kind of whoever opens the table is taken, as it was before
        // logs said their kind, so a request of logs has the table made
        // for logs, the log told so, and the spans read as logs. Held
        // here as what the server does today, and not as what is wanted.
        spans_left("acme.road_unsaid");
        assert_eq!(sent("acme.road_unsaid", Signal::Logs), Ok(()));
        assert_eq!((made_at(&made_in("acme.road_unsaid")).shape, std::fs::read(log_of("acme.road_unsaid").join(LOG_KIND_FILE)).unwrap()), (Shape::Otel, b"logs".to_vec()));
        drop(shard);
        tables.shutdown().unwrap();
        engine.shutdown().unwrap();
        // Every span as it was sent, where the log said what it holds.
        assert_eq!((rows_of(&made_in("acme.road_spans"), Shape::Traces), rows_of(&made_in("acme.road_unread"), Shape::Traces)), (Some(3 + 1), Some(3 + 1)));
        assert_eq!(rows_of(&made_in("acme.road_unsaid"), Shape::Otel), Some(3 + 1));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A `kind` that cannot be written, or cannot be synced, is an error
    /// that names the file.
    #[test]
    fn a_kind_that_cannot_be_written_or_synced_names_its_file() {
        let dir = scratch("log-kind-not-written");
        std::fs::create_dir_all(&dir).unwrap();
        let kind = dir.join(LOG_KIND_FILE);
        // In the file's place, something that opens for writing and takes
        // no such bytes, and something that takes them and cannot be
        // synced: a number that the process keeps of itself, and the
        // device that keeps nothing.
        for (stands_in, fails_to) in [("/proc/self/oom_score_adj", "write"), ("/dev/null", "sync")] {
            std::os::unix::fs::symlink(stands_in, &kind).unwrap();
            match keep_log_kind(&dir, Signal::Traces).map_err(|err| format!("{err:#}")) {
                Err(err) if err.starts_with("create ") => println!("skipped: {stands_in} does not open for writing here, to stand in for a file that fails to {fails_to}: {err}"),
                Err(err) => assert!(err.starts_with(&format!("{fails_to} {}: ", kind.display())), "{err:?}"),
                Ok(()) => println!("skipped: {stands_in} took the {fails_to} here, and stands in for no file that fails to {fails_to}"),
            }
            std::fs::remove_file(&kind).unwrap();
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn under_a_name_that_cannot_be_read_no_row_is_put_in_twice() {
        use clap::Parser;
        let dir = scratch("log-name-not-read");
        let (root, wal) = (format!("file://{}", dir.join("root").display()), dir.join("wal"));
        let flags = [
            "serve", "--ingest-threads", "1", "--workers", "2", "--remember-requests", "0", "--max-batch-age-secs", "0.1", "--commit-interval-secs", "0.1", "--sink", "null", "--tables-root", &root, "--new-tables", "--wal-dir",
            wal.to_str().unwrap(),
        ];
        let asked = Asked::parse_from(flags);
        let metrics = Arc::new(Metrics::default());
        let its = wal.join("tables").join("acme.named");
        let (file, name) = (its.join("shard-00").join("0000000000001-00000000.wal"), its.join("log-name"));
        let frame = crate::wal::frame_of(&logs(3), Encoding::Identity, None);
        let no_text: [u8; 3] = [0xff, 0xfe, 0xfd];
        let unread = |name: &std::path::Path| format!("the name of the log could not be read from {}", name.display());
        // What is of the table by now: its rows, whether the file is in
        // its log, and how many rows the servers have read from logs.
        let found = || (rows_at(&dir.join("root/acme/named")), file.exists(), metrics.records_in.load(Relaxed));
        // A server that starts on the log, reads what is left in it and
        // stops in order; or the failure of a start that ended.
        let run = || -> Result<(), String> {
            let (engine, tables, shards) = begin(&asked.serve, &metrics).map_err(|err| format!("{err:#}"))?;
            let tables = tables.unwrap();
            passes_over(&tables);
            drop(shards);
            tables.shutdown().unwrap();
            engine.shutdown().unwrap();
            Ok(())
        };
        // Three rows acknowledged for the table, in its log and nowhere
        // else. A server reads them into the table under the name it
        // makes the log, and lets the file go.
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(&file, &frame).unwrap();
        run().unwrap();
        assert_eq!(found(), (Some(3), false, 3));
        let named = std::fs::read(&name).unwrap();
        assert_eq!(named.len(), 32);
        // What a server leaves that is stopped between that commit and
        // letting the file go: the file, with its rows in the table. A
        // start finds the segment named by the commit, under the log's
        // name, and does not read it again.
        std::fs::write(&file, &frame).unwrap();
        run().unwrap();
        assert_eq!(found(), (Some(3), false, 3));
        // The same again, and the name cannot be read: bytes that are no
        // text, in a file that whoever runs this may write. And it reads
        // and is no name: zero bytes where the name was, which are text;
        // the name cut short. A start that went on under another name,
        // one made anew or what it read, would find no segment committed
        // under it, and read the file into the table a second time.
        for no_name in [no_text.to_vec(), vec![0u8; 32], named[..20].to_vec()] {
            std::fs::write(&file, &frame).unwrap();
            std::fs::write(&name, &no_name).unwrap();
            match run() {
                Err(err) => assert!(err.contains("opening the table acme.named") && err.contains(&unread(&name)), "{err:?}"),
                Ok(()) => panic!("a start went on under another name than the log's, and read again a file whose rows a commit under the log's name had put in the table: {:?} rows in the table, where 3 were given", rows_at(&dir.join("root/acme/named"))),
            }
            // Nothing was written over the file of the name, the file of
            // the log is where it was, and the table has its rows once.
            assert_eq!((std::fs::read(&name).unwrap(), found()), (no_name, (Some(3), true, 3)));
        }
        // The name put back as it was: the start lets the file go.
        std::fs::write(&name, &named).unwrap();
        run().unwrap();
        assert_eq!(found(), (Some(3), false, 3));
        // Later than the start it is the same, for a look and for a
        // request that names the table: another table, whose log has
        // three rows that no commit holds and a name that cannot be read.
        let (engine, tables, mut shards) = begin(&asked.serve, &metrics).unwrap();
        let (tables, shard) = (tables.unwrap(), shards.remove(0));
        passes_over(&tables);
        let later = wal.join("tables").join("acme.named_later");
        std::fs::create_dir_all(later.join("shard-00")).unwrap();
        std::fs::write(later.join("log-name"), no_text).unwrap();
        std::fs::write(later.join("shard-00").join("0000000000001-00000000.wal"), &frame).unwrap();
        let now = std::cell::Cell::new(Instant::now());
        let look = || tables.reopen_by(false, &|| now.get());
        let err = format!("{:#}", look().err().expect("a table whose log's name cannot be read"));
        assert!(err.contains("opening the table acme.named_later") && err.contains(&unread(&later.join("log-name"))), "{err}");
        // That is a reason of the table's own: it has a line of its own,
        // and its wait grows.
        assert_eq!(tables.unopened.lock().unwrap().get("acme.named_later").map(|before| (before.failures, before.own)), Some((1, true)));
        assert_eq!(give(&shard, &[(Some("acme.named_later"), 2)]), vec![Err(StatusCode::SERVICE_UNAVAILABLE)]);
        assert_eq!((std::fs::read(later.join("log-name")).unwrap(), metrics.records_in.load(Relaxed)), (no_text.to_vec(), 3));
        // Taken away by whoever looks after the server, the name is not
        // there, and one is made: the table is opened with its rows.
        std::fs::remove_file(later.join("log-name")).unwrap();
        now.set(now.get() + AFTER_UNOPENED_MOST);
        look().unwrap();
        assert_eq!(metrics.records_in.load(Relaxed), 6);
        drop(shard);
        tables.shutdown().unwrap();
        engine.shutdown().unwrap();
        assert_eq!((rows_at(&dir.join("root/acme/named")), rows_at(&dir.join("root/acme/named_later"))), (Some(3), Some(3)));
        // The server's own log has a name as well, and a start that
        // cannot read it ends.
        std::fs::write(wal.join("log-name"), no_text).unwrap();
        let err = run().expect_err("a start whose own log's name cannot be read");
        assert!(err.contains(&unread(&wal.join("log-name"))), "{err}");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_table_left_alone_waits_half_a_minute_at_the_most_is_said_once_and_is_forgotten_with_its_log() {
        use clap::Parser;
        // The numbers the guide states: a second after the first look
        // that fails for a reason of the table's own, twice as long after
        // each one more, and half a minute at the most. That is the
        // server's own, and not what a merge that fails waits at the
        // most, which is longer.
        let waits: Vec<u64> = (1..=10).map(|failures| left_alone_for(failures, AFTER_UNOPENED_FIRST).as_secs()).collect();
        assert_eq!(waits, [1, 2, 4, 8, 16, 30, 30, 30, 30, 30]);
        assert_eq!((left_alone_for(0, AFTER_UNOPENED_FIRST), left_alone_for(u32::MAX, AFTER_UNOPENED_FIRST)), (Duration::from_secs(1), AFTER_UNOPENED_MOST));
        // And the looks go by it: a table whose opening fails at every
        // look, tried again as each wait ends.
        let dir = scratch("left-alone-most");
        let (root, wal) = (format!("file://{}", dir.join("root").display()), dir.join("wal"));
        let flags = [
            "serve", "--ingest-threads", "1", "--workers", "2", "--remember-requests", "0", "--max-batch-age-secs", "0.1", "--commit-interval-secs", "0.1", "--sink", "null", "--tables-root", &root, "--new-tables", "--wal-dir",
            wal.to_str().unwrap(),
        ];
        let asked = Asked::parse_from(flags);
        let metrics = Arc::new(Metrics::default());
        let (engine, tables, shards) = begin(&asked.serve, &metrics).unwrap();
        let tables = tables.unwrap();
        passes_over(&tables);
        let file = wal.join("tables").join("acme.said_once").join("shard-00").join("0000000000001-00000000.wal");
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(&file, crate::wal::frame_of(&logs(3), Encoding::Identity, None)).unwrap();
        OPENING_FAILS_FOR.lock().unwrap().push((wal.clone(), "acme.said_once".to_string()));
        let now = std::cell::Cell::new(Instant::now());
        let look = || tables.reopen_by(false, &|| now.get());
        let before = || tables.unopened.lock().unwrap().get("acme.said_once").map(|before| (before.failures, before.own, before.not_before));
        let said = || SAID_OF_UNOPENED.lock().unwrap().iter().filter(|(log, _)| log == &wal).count();
        let mut waits = Vec::new();
        for n in 1..=12 {
            assert!(look().is_err());
            let (_, _, not_before) = before().expect("a table that was not opened");
            waits.push(not_before - now.get());
            now.set(not_before);
            if n == 3 {
                // A look that finds the catalog away for it, between two
                // that fail for the table's own reason: the wait does not
                // grow (it is what three failures brought it to, and not
                // what a fourth would), and the table is not said again
                // by the look after it, since its reason is the one last
                // said of it.
                CATALOG_AWAY_FOR.lock().unwrap().push("acme.said_once".to_string());
                assert!(look().is_err());
                assert_eq!(before().map(|(failures, own, not_before)| (failures, own, not_before - now.get())), Some((3, false, AFTER_UNOPENED * 4)));
                CATALOG_AWAY_FOR.lock().unwrap().retain(|table| table != "acme.said_once");
                now.set(now.get() + AFTER_UNOPENED * 4);
            }
        }
        assert_eq!(waits, (1..=12).map(|failures| left_alone_for(failures, AFTER_UNOPENED)).collect::<Vec<_>>());
        assert_eq!((waits[0], waits[1], waits[10], waits[11]), (AFTER_UNOPENED, AFTER_UNOPENED * 2, AFTER_UNOPENED_MOST, AFTER_UNOPENED_MOST));
        // Twelve looks that failed for the table's own reason and one
        // for the catalog's, and one line of the table.
        assert_eq!((before().map(|(failures, own, _)| (failures, own)), said()), (Some((12, true)), 1));
        // A request is opening the table: the look leaves it to the
        // request, and forgets nothing of the table, whose opening the
        // request may fail at as the looks did.
        let (opened, opening) = watch::channel(false);
        tables.open.blocking_lock().insert("acme.said_once".to_string(), Slot::Opening(opening));
        let err = format!("{:#}", look().err().expect("a table that a request is opening"));
        assert!(err.contains("is being opened for a request"), "{err}");
        assert_eq!(before().map(|(failures, own, _)| (failures, own)), Some((12, true)));
        tables.open.blocking_lock().remove("acme.said_once");
        drop(opened);
        // Its log is taken away while the server runs: the next look
        // finds nothing left to open, and remembers nothing of the table.
        let aside = dir.join("aside");
        std::fs::rename(wal.join("tables").join("acme.said_once"), &aside).unwrap();
        look().unwrap();
        assert!(tables.unopened.lock().unwrap().is_empty());
        // And put back: the table is new to the look, which says it
        // again and leaves it alone as after a first failure.
        std::fs::rename(&aside, wal.join("tables").join("acme.said_once")).unwrap();
        assert!(look().is_err());
        assert_eq!((before().map(|(failures, own, not_before)| (failures, own, not_before - now.get())), said()), (Some((1, true, AFTER_UNOPENED)), 2));
        // The directory of every table's log is gone: nothing is left to
        // open, and nothing is remembered.
        std::fs::remove_dir_all(wal.join("tables")).unwrap();
        look().unwrap();
        assert!(tables.unopened.lock().unwrap().is_empty());
        OPENING_FAILS_FOR.lock().unwrap().retain(|(log, _)| log != &wal);
        drop(shards);
        tables.shutdown().unwrap();
        engine.shutdown().unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_look_is_made_at_every_pass_until_the_server_is_ready_and_not_only_until_one_finds_every_table_open() {
        use clap::Parser;
        let dir = scratch("look-at-every-pass");
        let (root, wal) = (format!("file://{}", dir.join("root").display()), dir.join("wal"));
        let flags = [
            "serve", "--ingest-threads", "1", "--workers", "2", "--remember-requests", "0", "--max-batch-age-secs", "0.1", "--commit-interval-secs", "0.1", "--sink", "null", "--tables-root", &root, "--new-tables", "--wal-dir",
            wal.to_str().unwrap(),
        ];
        let asked = Asked::parse_from(flags);
        let metrics = Arc::new(Metrics::default());
        let (engine, tables, shards) = begin(&asked.serve, &metrics).unwrap();
        let tables = tables.unwrap();
        // The server's own passes are over: it is ready, with no table.
        passes_over(&tables);
        // The passes of a server that waits for the catalog since: not
        // ready.
        CATALOG_UNREACHED_AT.lock().unwrap().push(wal.clone());
        let err = format!("{:#}", tables.pass().err().expect("the catalog is away"));
        assert!(err.contains("the catalog was made to be away"), "{err}");
        // While it waits a table comes to have rows in the log and to be
        // in nobody's hands, as one does that was closed for want of
        // requests where the close failed.
        let file = wal.join("tables").join("acme.closed").join("shard-00").join("0000000000001-00000000.wal");
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(&file, crate::wal::frame_of(&logs(3), Encoding::Identity, None)).unwrap();
        // A pass that finds the catalog away still has not looked: the
        // look comes after the catalog's answer, and no table is opened
        // by a pass that fails for the catalog. A pass that looked first
        // had opened this one before it asked.
        let err = format!("{:#}", tables.pass().err().expect("the catalog is away"));
        assert!(err.contains("the catalog was made to be away"), "{err}");
        assert_eq!((tables.open.blocking_lock().len(), metrics.records_in.load(Relaxed)), (0, 0));
        // The catalog answers. The pass that finds it so looks after
        // it: the table is open and its rows are read before the
        // server is ready. A pass that looked no more once a look had
        // found every table open were ready with three acknowledged rows
        // in the log and no table to commit them.
        CATALOG_UNREACHED_AT.lock().unwrap().retain(|log| log != &wal);
        tables.pass().unwrap();
        assert_eq!((tables.open.blocking_lock().len(), metrics.records_in.load(Relaxed)), (1, 3));
        drop(shards);
        tables.shutdown().unwrap();
        engine.shutdown().unwrap();
        assert_eq!(rows_at(&dir.join("root/acme/closed")), Some(3));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_table_being_closed_is_not_open_to_a_look_until_it_is_closed() {
        use clap::Parser;
        let dir = scratch("table-being-closed");
        let (root, wal) = (format!("file://{}", dir.join("root").display()), dir.join("wal"));
        let flags = [
            "serve", "--ingest-threads", "1", "--workers", "2", "--remember-requests", "0", "--max-batch-age-secs", "0.1", "--commit-interval-secs", "0.1", "--sink", "null", "--tables-root", &root, "--new-tables", "--wal-dir",
            wal.to_str().unwrap(),
        ];
        let asked = Asked::parse_from(flags);
        let metrics = Arc::new(Metrics::default());
        let (engine, tables, shards) = begin(&asked.serve, &metrics).unwrap();
        let tables = tables.unwrap();
        passes_over(&tables);
        let file = |table: &str| wal.join("tables").join(table).join("shard-00").join("0000000000001-00000000.wal");
        for (table, rows) in [("acme.idle", 3), ("acme.other", 5)] {
            std::fs::create_dir_all(file(table).parent().unwrap()).unwrap();
            std::fs::write(file(table), crate::wal::frame_of(&logs(rows), Encoding::Identity, None)).unwrap();
        }
        // One of two tables with rows in the log is being closed for want
        // of requests, and its last rows are not committed yet. The look
        // opens the other and does not take the first for open: it is
        // not ready.
        let (_done, wait) = watch::channel(false);
        tables.open.blocking_lock().insert("acme.idle".to_string(), Slot::Closing(wait));
        let err = format!("{:#}", tables.reopen(false).err().expect("a table that is not closed yet"));
        assert!(err.contains("the table acme.idle has rows left in the log and is being closed for want of requests"), "{err}");
        assert_eq!((tables.open.blocking_lock().len(), metrics.records_in.load(Relaxed)), (2, 5));
        // The close fails: the rows are in the log still, and the table
        // is in nobody's hands. The next look opens it. Had the look
        // counted it as open, the server were ready with three
        // acknowledged rows in the log and no table to commit them.
        tables.open.blocking_lock().remove("acme.idle");
        tables.reopen(false).unwrap();
        assert_eq!((tables.open.blocking_lock().len(), metrics.records_in.load(Relaxed)), (2, 3 + 5));
        // One being closed that has nothing left in the log is nothing
        // to wait for.
        let (_done, wait) = watch::channel(false);
        tables.open.blocking_lock().insert("acme.closed".to_string(), Slot::Closing(wait));
        std::fs::create_dir_all(wal.join("tables").join("acme.closed").join("shard-00")).unwrap();
        tables.reopen(false).unwrap();
        tables.open.blocking_lock().remove("acme.closed");
        drop(shards);
        tables.shutdown().unwrap();
        engine.shutdown().unwrap();
        for (table, rows) in [("idle", 3), ("other", 5)] {
            assert_eq!(rows_at(&dir.join(format!("root/acme/{table}"))), Some(rows));
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_table_not_opened_for_damage_in_its_log_does_not_keep_the_others_logs_from_being_read() {
        use clap::Parser;
        let dir = scratch("tables-beside-damage");
        let (root, wal) = (format!("file://{}", dir.join("root").display()), dir.join("wal"));
        let flags = [
            "serve", "--ingest-threads", "1", "--workers", "2", "--remember-requests", "0", "--max-batch-age-secs", "0.1", "--commit-interval-secs", "0.1", "--sink", "null", "--tables-root", &root, "--new-tables", "--wal-dir",
            wal.to_str().unwrap(), "--wal-stop-at-damage",
        ];
        // A server told to stop at damage that started with no table's log
        // to read, as one does that starts while the catalog is away.
        let asked = Asked::parse_from(flags);
        let metrics = Arc::new(Metrics::default());
        let (engine, tables, shards) = begin(&asked.serve, &metrics).unwrap();
        let tables = tables.unwrap();
        passes_over(&tables);
        const GOOD: usize = 40;
        let file = |table: &str| wal.join("tables").join(table).join("shard-00").join("0000000000001-00000000.wal");
        let put = |table: &str, bytes: &[u8]| {
            std::fs::create_dir_all(file(table).parent().unwrap()).unwrap();
            std::fs::write(file(table), bytes).unwrap();
        };
        let frames = [crate::wal::frame_of(&logs(3), Encoding::Identity, None), crate::wal::frame_of(&logs(5), Encoding::Identity, None), crate::wal::frame_of(&logs(7), Encoding::Identity, None)];
        let mut damaged = frames.concat();
        damaged[frames[0].len() + crate::wal::FRAME_HEADER + 4] ^= 0x20;
        // Two whose logs are damaged, one whose name comes before every
        // other's and one after, and between them the logs of forty tables
        // with two rows each, more than twice what a look opens at once.
        // Nothing is known of any of them before the one look that finds
        // the two damaged: neither is opened, the first is what is said,
        // and every other table is opened all the same, in that look.
        put("acme.a_spoiled", &damaged);
        put("acme.z_spoiled", &damaged);
        for n in 0..GOOD {
            put(&format!("acme.t{n:02}"), &crate::wal::frame_of(&logs(2), Encoding::Identity, None));
        }
        let now = std::cell::Cell::new(Instant::now());
        let look = || tables.reopen_by(false, &|| now.get());
        let failures = || tables.unopened.lock().unwrap().get("acme.a_spoiled").map(|before| before.failures);
        let err = format!("{:#}", look().err().expect("the opening of a table whose log is damaged"));
        assert!(err.contains("opening the table acme.a_spoiled") && err.contains(&format!("the log is damaged in {}", file("acme.a_spoiled").display())), "{err}");
        assert_eq!((tables.damaged.lock().unwrap().len(), failures()), (2, Some(1)));
        assert_eq!((tables.open.blocking_lock().len(), metrics.records_in.load(Relaxed)), (GOOD, 2 * GOOD as u64));
        // Then the logs of forty tables more, and a look once the two are
        // tried again. The two are known to be damaged by now, and the
        // opening of such a table fails at its first line: the first by
        // its name has failed before another's opening has got anywhere,
        // however fast the machine, and a look that ended at the first
        // table it could not open would have opened fifteen of the forty
        // at the most. This one opens all forty, says the same of the
        // two and reads nothing of theirs again: their logs are not read
        // a second time.
        for n in 0..GOOD {
            put(&format!("acme.u{n:02}"), &crate::wal::frame_of(&logs(2), Encoding::Identity, None));
        }
        now.set(now.get() + AFTER_UNOPENED);
        let err = format!("{:#}", look().err().expect("the same"));
        assert!(err.contains("opening the table acme.a_spoiled") && err.contains(&format!("the log is damaged in {}", file("acme.a_spoiled").display())), "{err}");
        assert_eq!(failures(), Some(2));
        assert_eq!((tables.open.blocking_lock().len(), metrics.records_in.load(Relaxed)), (2 * GOOD, 4 * GOOD as u64));
        // And the next look, at the same moment, leaves the two alone and
        // says the same of them.
        let again = format!("{:#}", look().err().expect("the same"));
        assert!(again.contains("the table acme.a_spoiled could not be opened") && again.contains(&format!("the log is damaged in {}", file("acme.a_spoiled").display())), "{again}");
        assert_eq!((tables.open.blocking_lock().len(), metrics.records_in.load(Relaxed)), (2 * GOOD, 4 * GOOD as u64));
        // Each counted once, as a file found damaged, though the server
        // was told to stop at them and kept neither.
        assert_eq!((tables.damaged.lock().unwrap().len(), metrics.wal_damaged_files.load(Relaxed)), (2, 2));
        for spoiled in ["acme.a_spoiled", "acme.z_spoiled"] {
            assert_eq!(std::fs::read(file(spoiled)).unwrap(), damaged);
        }
        // The log of one of the two is taken away while the server runs.
        // The look forgets that table and fails for the other alone; and
        // the table is not opened for a request even so, by a server told
        // to stop at damage that found it: until it is started again.
        std::fs::remove_dir_all(wal.join("tables").join("acme.z_spoiled")).unwrap();
        now.set(now.get() + AFTER_UNOPENED_MOST);
        let err = format!("{:#}", look().err().expect("the one whose log is there"));
        assert!(err.contains("opening the table acme.a_spoiled"), "{err}");
        let unopened: Vec<String> = tables.unopened.lock().unwrap().keys().cloned().collect();
        assert_eq!(unopened, ["acme.a_spoiled"]);
        let refused = format!("{:#}", tables.start(&TableName::parse("acme.z_spoiled").unwrap(), Signal::Logs).err().expect("a table whose log was found damaged"));
        assert!(refused.contains("the log is damaged in") && refused.contains("acme.z_spoiled"), "{refused}");
        assert_eq!(tables.damaged.lock().unwrap().len(), 2);
        drop(shards);
        tables.shutdown().unwrap();
        engine.shutdown().unwrap();
        for table in ["t00".to_string(), format!("t{:02}", GOOD - 1), "u00".to_string(), format!("u{:02}", GOOD - 1)] {
            assert_eq!(rows_at(&dir.join(format!("root/acme/{table}"))), Some(2));
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_tables_open_that_fails_part_way_through_its_log_puts_no_row_in_twice() {
        use clap::Parser;
        let dir = scratch("table-open-fails");
        let (root, wal) = (format!("file://{}", dir.join("root").display()), dir.join("wal"));
        let shard_dir = wal.join("tables/acme.logs/shard-00");
        let (first, second) = (shard_dir.join("0000000000001-00000000.wal"), shard_dir.join("0000000000001-00000001.wal"));
        let flags = ["serve", "--ingest-threads", "1", "--workers", "2", "--remember-requests", "0", "--max-batch-age-secs", "0.1", "--commit-interval-secs", "0.1", "--sink", "null", "--tables-root", &root, "--new-tables", "--wal-dir", wal.to_str().unwrap()];
        let asked = Asked::parse_from(flags);
        let metrics = Arc::new(Metrics::default());
        let (engine, tables, mut shards) = begin(&asked.serve, &metrics).unwrap();
        let (tables, shard) = (tables.unwrap(), shards.remove(0));
        passes_over(&tables);
        // Two files of the table's log, which nobody has read yet, and the
        // second cannot be read when its turn comes: a disk that gives an
        // error for its blocks, after the first was read and handed on.
        std::fs::create_dir_all(&shard_dir).unwrap();
        std::fs::write(&first, crate::wal::frame_of(&logs(3), Encoding::Identity, None)).unwrap();
        std::fs::write(&second, crate::wal::frame_of(&logs(5), Encoding::Identity, None)).unwrap();
        crate::wal::UNREADABLE.lock().unwrap().push(second.clone());
        // The table is not opened, the sender is told to send again, and
        // the log is none that is known damaged.
        assert_eq!(give(&shard, &[(Some("acme.logs"), 2)]), vec![Err(StatusCode::SERVICE_UNAVAILABLE)]);
        assert!(tables.damaged.lock().unwrap().is_empty());
        assert!(second.exists());
        // What was read before the file that failed is in the table by
        // now, and its file is gone from the log: the opening saw its
        // engine out before it gave up, and left nothing of the first
        // file for the next opening to read a second time.
        assert!(!first.exists());
        assert_eq!(rows_at(&dir.join("root/acme/logs")), Some(3));
        // The disk gives the file again, and the next request that names
        // the table opens it: with the rows of the first file once.
        crate::wal::UNREADABLE.lock().unwrap().retain(|file| file != &second);
        assert_eq!(give(&shard, &[(Some("acme.logs"), 2)]), vec![Ok(())]);
        drop(shard);
        tables.shutdown().unwrap();
        engine.shutdown().unwrap();
        assert_eq!(rows_at(&dir.join("root/acme/logs")), Some(3 + 5 + 2));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A gzip body of several members is a request like another: all its
    /// rows are taken and stored, and read back from the log by a server
    /// told that a request has fewer. What follows the last and is no member
    /// refuses the body.
    #[test]
    fn a_body_of_several_members_is_taken_whole_and_read_back_whole() {
        let dir = scratch("several-members");
        let (wal, left) = (dir.join("wal"), dir.join("left"));
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let zip = |part: &[u8]| crate::bench::compress(Encoding::Gzip, part).unwrap();
        // Its log is one segment, until it is told to be done with it.
        let (metrics, engine, _, shard) = begun(&["--sink", "null", "--wal-dir", wal.to_str().unwrap(), "--max-request-rows", "2000000", "--segment-mb", "64", "--max-segment-age-secs", "3600"]);
        // More rows than a server takes of one request unless told, a
        // member with less than that.
        let many = [logs(3).to_vec(), crate::room::tests::request(crate::batch::Shape::Otel, 4, 600_000, &[]), crate::room::tests::request(crate::batch::Shape::Otel, 5, 600_000, &[])];
        let body = Bytes::from(many.iter().flat_map(|part| zip(part)).collect::<Vec<_>>());
        let gzip = [("content-type", "application/x-protobuf"), ("content-encoding", "gzip")];
        let sent = |body: &[u8]| rt.block_on(posted(&shard, false, "/v1/logs", &gzip, Bytes::copy_from_slice(body))).0;
        assert_eq!(sent(&body), StatusCode::OK);
        assert_eq!((metrics.records_in.load(Relaxed), metrics.wire_bytes_in.load(Relaxed)), (1_200_003, body.len() as u64));
        // As one, and compressed by the server.
        let (wire, kept) = for_the_log(&shard, &Bytes::from(many.concat()));
        assert_eq!((kept, metrics.wal_bytes.load(Relaxed)), (Encoding::Zstd, (crate::wal::FRAME_HEADER + wire.len()) as u64));
        // By gRPC as well.
        let two = [zip(&logs(4)), zip(&logs(5))].concat();
        let framed = |message: &[u8]| Bytes::from([&[1][..], &(message.len() as u32).to_be_bytes(), message].concat());
        let grpc = |message: &[u8]| rt.block_on(posted(&shard, true, Signal::Logs.routes().1, &[("content-type", "application/grpc"), ("te", "trailers"), ("grpc-encoding", "gzip")], framed(message))).3;
        assert_eq!(grpc(&two).as_deref(), Some("0"));
        // What is no member after one, and after two; and bytes that say, as
        // a member's last four do, that it is more than a request may be.
        for after in [&b"\n"[..], b"\r\n", &[0; 600], b"\xff\xff\xff\x7f"] {
            let refused = if after.ends_with(b"\x7f") { StatusCode::PAYLOAD_TOO_LARGE } else { StatusCode::BAD_REQUEST };
            assert_eq!((sent(&[&zip(&logs(2)), after].concat()), sent(&[&two, after].concat())), (refused, refused), "{after:?}");
            assert_ne!(grpc(&[&two, after].concat()).as_deref(), Some("0"), "{after:?}");
        }
        assert_eq!(metrics.records_in.load(Relaxed), 1_200_012);
        // What a kill would leave: all of it acknowledged, and in no commit.
        for file in walkdir(&wal) {
            let to = left.join(file.strip_prefix(&wal).unwrap());
            std::fs::create_dir_all(to.parent().unwrap()).unwrap();
            std::fs::copy(&file, &to).unwrap();
        }
        assert_eq!(metrics.segments.load(Relaxed), 0);
        rt.block_on(shard.seal_now());
        drop(rt);
        drop(shard);
        engine.shutdown().unwrap();
        let table = format!("file://{}", dir.join("table").display());
        let (metrics, engine, _, shard) = begun(&["--sink", &table, "--wal-dir", left.to_str().unwrap()]);
        assert_eq!(metrics.records_in.load(Relaxed), 1_200_012);
        drop(shard);
        engine.shutdown().unwrap();
        assert_eq!(rows_at(&dir.join("table")), Some(1_200_012));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_request_taken_under_a_larger_limit_is_read_back_by_a_server_told_a_smaller_one() {
        let dir = scratch("limit-between");
        let (wal, left) = (dir.join("wal"), dir.join("left"));
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        // As a request that arrives compressed is decompressed and taken.
        let send = |shard: &Arc<Shard>, wire: &Bytes| -> Result<(), StatusCode> {
            let payload = decompress(Encoding::Zstd, wire.clone(), shard.limits.decompressed).map_err(|Refusal(status, _)| status)?.0;
            rt.block_on(take(shard, Addressed::logs(None), wire.clone(), Encoding::Zstd, payload)).map(|_| ()).map_err(|Refusal(status, _)| status)
        };
        // A hundred thousand rows: more than two mebibytes decompressed.
        let plain = logs(100_000);
        assert!(plain.len() > 2 << 20 && plain.len() < 8 << 20);
        let zipped = Bytes::from(crate::bench::compress(Encoding::Zstd, &plain).unwrap());
        // A server told it may take eight mebibytes a request takes it.
        let (metrics, engine, _, shard) = begun(&["--sink", "null", "--wal-dir", wal.to_str().unwrap(), "--max-decompressed-mb", "8"]);
        assert_eq!(send(&shard, &zipped), Ok(()));
        assert_eq!(metrics.records_in.load(Relaxed), 100_000);
        // What a kill would leave now: the request acknowledged, in the
        // log and in no commit.
        for file in walkdir(&wal) {
            let to = left.join(file.strip_prefix(&wal).unwrap());
            std::fs::create_dir_all(to.parent().unwrap()).unwrap();
            std::fs::copy(&file, &to).unwrap();
        }
        rt.block_on(shard.seal_now());
        drop(shard);
        engine.shutdown().unwrap();
        // The server started on that log is told one mebibyte: the limit
        // is for what it takes, and what was acknowledged is read back.
        let (metrics, engine, _, shard) = begun(&["--sink", "null", "--wal-dir", left.to_str().unwrap(), "--max-decompressed-mb", "1"]);
        assert_eq!(metrics.records_in.load(Relaxed), 100_000);
        assert_eq!(send(&shard, &zipped), Err(StatusCode::PAYLOAD_TOO_LARGE));
        assert_eq!(metrics.records_in.load(Relaxed), 100_000);
        rt.block_on(shard.seal_now());
        drop(shard);
        engine.shutdown().unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// One row is not cut in two, so what one may be is what a worker has the
    /// memory to write. A request with a larger one is refused whole, before
    /// it is logged; and one that is in the log, whose sender was told that
    /// it is taken, is replayed by a server that is told less.
    #[test]
    fn a_request_with_a_row_larger_than_one_may_be_is_refused_whole() {
        use crate::room::tests::{attribute, message, saying, text};
        let dir = scratch("row");
        let (wal, left) = (dir.join("wal"), dir.join("left"));
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let send = |shard: &Arc<Shard>, body: Vec<u8>| {
            let body = Bytes::from(body);
            rt.block_on(take(shard, Addressed::logs(None), body.clone(), Encoding::Identity, body)).map(|_| ()).map_err(|Refusal(status, said)| (status, said.into_owned()))
        };
        const MIB: usize = 1 << 20;
        let resource = |bytes: usize| message(&[(1, &message(&[(1, &attribute(b"k", &text(&b"v".repeat(bytes))))]))]);
        let with = |bytes: usize, around: usize| saying(crate::batch::Shape::Otel, &[&[], &resource(around), &[], &[]], 1, &message(&[(5, &text(&b"t".repeat(bytes)))]));
        let among = |large: Vec<u8>| [logs(3).to_vec(), large, logs(4).to_vec()].concat();
        // Its sender is told which it is, however many stand before it.
        let refused = |resource: usize, sent: usize, most: usize| {
            Err((StatusCode::PAYLOAD_TOO_LARGE, format!("log record 1 of resource {resource}, scope 1, each counted from 1 in the request, is larger than a row may be here: it was sent as {sent} bytes, and its columns with what stands around it come to more than {most} MiB (--max-row-mb). Nothing of the request was taken")))
        };
        // Its time, and around its text the tags and lengths of two messages.
        let varint = |n: usize| (n.max(1).ilog2() / 7 + 1) as usize;
        let sent = |bytes: usize| {
            let text = 1 + varint(bytes) + bytes;
            9 + 1 + varint(text) + text
        };

        let (metrics, engine, _, shard) = begun(&["--sink", "null", "--wal-dir", wal.to_str().unwrap(), "--max-row-mb", "2"]);
        assert_eq!(send(&shard, among(with(2 * MIB - 4_096, 0))), Ok(()));
        assert_eq!(metrics.records_in.load(Relaxed), 8);
        assert_eq!(send(&shard, among(with(2 * MIB, 0))), refused(2, sent(2 * MIB), 2));
        // By what stands around it alone, and with that, where neither is too
        // much by itself.
        assert_eq!(send(&shard, among(with(0, 2 * MIB))), refused(2, sent(0), 2));
        assert_eq!((send(&shard, among(with(MIB, MIB))), metrics.records_in.load(Relaxed)), (refused(2, sent(MIB), 2), 8));
        assert_eq!((send(&shard, with(MIB, 0)), send(&shard, with(0, MIB))), (Ok(()), Ok(())));
        // What a kill would leave now.
        for file in walkdir(&wal) {
            let to = left.join(file.strip_prefix(&wal).unwrap());
            std::fs::create_dir_all(to.parent().unwrap()).unwrap();
            std::fs::copy(&file, &to).unwrap();
        }
        rt.block_on(shard.seal_now());
        drop(shard);
        engine.shutdown().unwrap();
        let (metrics, engine, _, shard) = begun(&["--sink", "null", "--wal-dir", left.to_str().unwrap(), "--max-row-mb", "1"]);
        assert_eq!((metrics.records_in.load(Relaxed), send(&shard, with(MIB, 0))), (10, refused(1, sent(MIB), 1)));
        rt.block_on(shard.seal_now());
        drop(shard);
        engine.shutdown().unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_server_of_one_table_takes_no_request_that_names_one() {
        let (metrics, engine, tables, shard) = begun(&["--sink", "null", "--no-wal"]);
        assert!(tables.is_none());
        let answers = give(&shard, &[(None, 4), (Some("logs"), 1)]);
        assert_eq!(answers, vec![Ok(()), Err(StatusCode::NOT_FOUND)]);
        assert_eq!(metrics.records_in.load(Relaxed), 4);
        drop(shard);
        engine.shutdown().unwrap();
    }

    #[test]
    fn rows_left_in_the_log_of_a_named_table_reach_it_when_the_server_starts() {
        let dir = scratch("left");
        let (root, wal) = (format!("file://{}", dir.join("root").display()), dir.join("wal"));
        // What a server that stopped at once would have left: a request
        // acknowledged for the table acme.logs, in its log and nowhere else.
        {
            let writer = WalWriter::spawn(wal.join("tables/acme.logs/shard-00"), 0, WalSync::Data, Arc::new(Metrics::default())).unwrap();
            writer.open_segment(0);
            let seq = writer.append(0, logs(9), Encoding::Identity, None);
            let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            rt.block_on(writer.wait_durable(seq)).unwrap();
            writer.close_segment(0);
        }
        let (metrics, engine, tables, shard) = begun(&["--sink", "null", "--tables-root", &root, "--new-tables", "--wal-dir", wal.to_str().unwrap()]);
        // Nobody has named the table since the server started.
        assert_eq!(metrics.records_in.load(Relaxed), 9);
        drop(shard);
        tables.unwrap().shutdown().unwrap();
        engine.shutdown().unwrap();
        assert_eq!(rows_at(&dir.join("root/acme/logs")), Some(9));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A start says how far it is now and then while it reads tables' logs
    /// back, and nothing once every table is open or the start has ended.
    #[test]
    fn a_start_says_how_far_it_is_while_it_reads_logs_back() {
        // One table of three open until two lines are said, then all.
        let (began, lines, said) = (Instant::now(), std::cell::Cell::new(0), std::cell::RefCell::new(Vec::new()));
        say_while_opening(3, Duration::from_millis(100), || Some(if lines.get() < 2 { 1 } else { 3 }), |line| {
            said.borrow_mut().push(line);
            lines.set(lines.get() + 1);
        });
        let said = said.into_inner();
        assert!(began.elapsed() >= Duration::from_millis(200), "{said:?}");
        assert_eq!(said.len(), 2, "{said:?}");
        assert!(said.iter().all(|line| line.starts_with("the start has opened 1 of the 3 tables with rows left in the log after ") && line.ends_with(" s, and listens once it has read back the others' logs")), "{said:?}");
        let mut said = Vec::new();
        say_while_opening(3, Duration::from_millis(10), || None, |line| said.push(line));
        say_while_opening(3, Duration::from_millis(10), || Some(3), |line| said.push(line));
        assert!(said.is_empty(), "{said:?}");
    }

    /// Told nothing, the log may have half of what its disk has for it
    /// behind rows not yet committed: what is free and what the log holds,
    /// not half of the disk. The line at the start says so; a bound that was
    /// told stays as it was told.
    #[test]
    fn a_bound_nobody_told_is_half_of_what_the_logs_disk_has_for_it() {
        const MIB: u64 = 1 << 20;
        // A disk of 885 GB with 232 GB free and 2 GiB of the log's own.
        let (most, said) = uncommitted_bound(None, Some((221_253 * MIB, 2_048 * MIB)));
        assert_eq!(most, Some(111_650));
        assert_eq!(said, "rows stored and not yet committed may have 111650 MiB of the log behind them: half of the 223301 MiB its disk has for it, 221253 free and 2048 of the log's own (--max-uncommitted-mb)");
        assert_eq!(uncommitted_bound(Some(4_000), Some((221_253 * MIB, 0))), (Some(4_000), "rows stored and not yet committed may have 4000 MiB of the log behind them".to_string()));
        // No log, and nothing told: the engine's own.
        assert_eq!(uncommitted_bound(None, None).0, None);
        // A full disk still has a MiB.
        assert_eq!(uncommitted_bound(None, Some((0, 0))).0, Some(1));
    }

    /// A server's log is bounded by half of what its disk has for it now,
    /// what is free there and what the log holds, and the line at the start
    /// says so; a bound that is told stays as told. Told or not, what merges
    /// leave the log on its disk keeps a sixteenth of that same figure, and
    /// what the workers' open batches may hold.
    #[test]
    fn a_servers_log_and_its_room_are_bounded_by_what_its_disk_has_for_it() {
        use clap::Parser;
        const MIB: u64 = 1 << 20;
        let dir = std::env::temp_dir().join(format!("siglake-bound-{}", uuid::Uuid::now_v7().simple()));
        std::fs::create_dir_all(dir.join("shard-0")).unwrap();
        std::fs::write(dir.join("shard-0").join("00000001.wal"), vec![7u8; 64 << 20]).unwrap();
        let (wal, (free, held)) = (dir.to_str().unwrap(), crate::wal::at_start(&dir).unwrap());
        assert!(held >= 64 * MIB, "{held}");
        // What other tests write meanwhile may change what is free, by a
        // little; the disk's size is more by all else that is on it.
        let now = |start: u64| start.abs_diff(free + held) < 256 * MIB;
        let requests = |asked: &ServeArgs| (requests_budget_mib(asked.ingest_threads.max(1), asked.engine.workers, asked.segment_mb, asked.max_segments, crate::metrics::memory_and_whence().0) as u64) * MIB;
        // Told nothing.
        let mut asked = Asked::parse_from(["serve", "--wal-dir", wal, "--workers", "3", "--batch-mb", "40"]);
        let mut said = Vec::new();
        let reserve = bound_the_log(&mut asked.serve, |line| said.push(line)).unwrap();
        assert!(now(reserve.start), "{reserve:?}: {free} free and {held} held");
        let most = ((reserve.start / 2) >> 20) as usize;
        assert_eq!(asked.serve.engine.max_uncommitted_mb, Some(most));
        assert_eq!(said, [format!("rows stored and not yet committed may have {most} MiB of the log behind them: half of the {} MiB its disk has for it, {} free and {} of the log's own (--max-uncommitted-mb)", reserve.start >> 20, (reserve.start - held) >> 20, held >> 20)]);
        assert_eq!((reserve.most, reserve.unplaced, reserve.batches), (most as u64 * MIB, requests(&asked.serve), 3 * 40 * MIB));
        // Told.
        let mut asked = Asked::parse_from(["serve", "--wal-dir", wal, "--workers", "2", "--batch-mb", "24", "--max-uncommitted-mb", "4000"]);
        let mut said = Vec::new();
        let reserve = bound_the_log(&mut asked.serve, |line| said.push(line)).unwrap();
        assert_eq!(asked.serve.engine.max_uncommitted_mb, Some(4000));
        assert_eq!(said, ["rows stored and not yet committed may have 4000 MiB of the log behind them"]);
        assert!(now(reserve.start), "{reserve:?}: {free} free and {held} held");
        assert_eq!((reserve.most, reserve.unplaced, reserve.batches), (4000 * MIB, requests(&asked.serve), 2 * 24 * MIB));
        // No log: nothing beside it, and the engine's own bound.
        let mut asked = Asked::parse_from(["serve", "--no-wal"]);
        let mut said = Vec::new();
        assert!(bound_the_log(&mut asked.serve, |line| said.push(line)).is_none());
        assert_eq!((asked.serve.engine.max_uncommitted_mb, said), (None, vec![format!("rows stored and not yet committed may have {} MiB of the log behind them", crate::sink::Waiting::MIB)]));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A server that is told no `--batch-mb` keeps room on its log's disk
    /// for the batches its engine will have: for each worker what its memory
    /// gives one, and not some other figure.
    #[test]
    fn a_server_told_no_batch_mb_keeps_room_for_the_batches_its_memory_gives() {
        use clap::Parser;
        let dir = std::env::temp_dir().join(format!("siglake-batches-{}", uuid::Uuid::now_v7().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        // Workers, the GiB the process may use, and the MiB of a batch.
        for (workers, gib, batch) in [(8, 4, 73), (16, 48, 438), (16, 64, 512), (1, 3, 146)] {
            crate::metrics::MEMORY_HERE.set(gib << 30);
            let mut asked = Asked::parse_from(["serve", "--wal-dir", dir.to_str().unwrap(), "--workers", &workers.to_string()]);
            let reserve = bound_the_log(&mut asked.serve, |_| {});
            crate::metrics::MEMORY_HERE.set(0);
            assert_eq!(reserve.unwrap().batches, (workers * batch) << 20, "{workers} workers in {gib} GiB");
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// The start itself tells merges and folds what to leave the log on its
    /// disk, before it opens a table. It is run up to where it reads the
    /// log's name, which here is none.
    #[test]
    fn a_start_tells_merges_and_folds_what_to_leave_its_log() {
        use clap::Parser;
        // What is told is told the process: no test that looks at the room
        // beside a log runs meanwhile, and it is taken back at once.
        let _alone = crate::merge::BESIDE_TESTS.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let dir = std::env::temp_dir().join(format!("siglake-tells-{}", uuid::Uuid::now_v7().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("log-name"), b"no name").unwrap();
        let before = crate::merge::beside_log(&dir).is_some();
        let asked = Asked::parse_from(["serve", "--wal-dir", dir.to_str().unwrap(), "--workers", "3", "--batch-mb", "40", "--max-uncommitted-mb", "50"]);
        let ended = run_serve(asked.serve);
        let told = crate::merge::beside_log(&dir);
        crate::merge::no_log_beside();
        let ended = format!("{:#}", ended.unwrap_err());
        assert!(ended.contains("the name of the log could not be read"), "{ended}");
        assert!(!before);
        let (reserve, _) = told.expect("merges and folds are told of the log");
        assert_eq!((reserve.most, reserve.batches), (50 << 20, (3 * 40) << 20));
        assert!(reserve.start > 0 && reserve.unplaced > 0, "{reserve:?}");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// The requests that wait are in the count of the server's, and its
    /// engine's workers are held to it: a batch is cut where it has no room.
    #[test]
    fn a_servers_count_has_its_requests_and_holds_its_workers() {
        let (_, engine, _, shard) = begun(&["--sink", "null", "--no-wal"]);
        assert_eq!(engine.held().said_for_tests(), 0);
        let waiting = shard.permits.clone().try_acquire_many_owned(3).unwrap();
        assert_eq!(engine.held().said_for_tests(), 3 * PERMIT_BYTES as u64);
        drop(waiting);
        assert_eq!(engine.held().said_for_tests(), 0);
        drop(shard);
        engine.shutdown().unwrap();
        // One that may hold a MiB cuts the batch of requests of more.
        let (metrics, engine, _, shard) = begun(&["--sink", "null", "--no-wal", "--ingest-memory-mb", "1"]);
        assert_eq!(give(&shard, &[(None, 30_000), (None, 30_000)]), vec![Ok(()), Ok(())]);
        drop(shard);
        engine.shutdown().unwrap();
        assert_eq!(metrics.records_in.load(Relaxed), 60_000);
        assert!(metrics.batches_cut_by_memory.load(Relaxed) > 0);
    }

    #[test]
    fn a_request_that_finds_no_memory_for_its_segment_waits_for_it_with_nothing_held() {
        // Room for one MiB of segments in all, and requests of more than
        // half of one: the second does not fit beside the first, so the
        // first goes to the workers as it is, and the second is taken when
        // they have decoded it.
        let (metrics, engine, _, shard) = begun(&["--sink", "null", "--no-wal", "--segment-mb", "1", "--max-segments", "1"]);
        let rows = 30_000;
        assert!(logs(rows).len() > 512 << 10 && logs(rows).len() < 1 << 20);
        let answers = give(&shard, &[(None, rows), (None, rows), (None, rows)]);
        assert_eq!(answers, vec![Ok(()), Ok(()), Ok(())]);
        assert_eq!(metrics.records_in.load(Relaxed), 3 * rows as u64);
        drop(shard);
        engine.shutdown().unwrap();
        assert_eq!(metrics.segments.load(Relaxed), 3);
    }

    /// A request that has to be looked at waits for those before it as long
    /// as it may wait for room, and is told to send again. Others are taken
    /// meanwhile.
    #[test]
    fn a_request_waits_for_a_look_no_longer_than_for_room() {
        let (metrics, engine, _, shard) = begun(&["--sink", "null", "--no-wal", "--max-wait-secs", "0.1"]);
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let send = |body: &Bytes| rt.block_on(take(&shard, Addressed::logs(None), body.clone(), Encoding::Identity, body.clone())).map(|_| ()).map_err(|Refusal(status, _)| status);
        let looked_at = Bytes::from(crate::room::tests::only_counted_large(crate::batch::Shape::Otel));
        let looks = rt.block_on(LOOKS.acquire_many(2)).unwrap();
        assert_eq!((send(&looked_at), send(&logs(3))), (Err(StatusCode::TOO_MANY_REQUESTS), Ok(())));
        assert_eq!((metrics.refused_full.load(Relaxed), metrics.records_in.load(Relaxed)), (1, 3));
        drop(looks);
        assert_eq!(send(&looked_at), Ok(()));
        drop(shard);
        engine.shutdown().unwrap();
    }

    /// What a resource says once is written in every row under it: a short
    /// request may be more than a table can be given of one.
    #[test]
    fn a_request_whose_rows_would_repeat_too_much_is_refused_before_it_is_logged() {
        let dir = std::env::temp_dir().join(format!("siglake-server-repeats-{}", std::process::id()));
        std::fs::remove_dir_all(&dir).ok();
        let (metrics, engine, _, shard) = begun(&["--sink", "null", "--wal-dir", dir.to_str().unwrap()]);
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let send = |body: Vec<u8>| {
            let body = Bytes::from(body);
            rt.block_on(take(&shard, Addressed::logs(None), body.clone(), Encoding::Identity, body)).map(|_| ()).map_err(|Refusal(status, said)| (status, said.into_owned()))
        };
        let request = |name, rows| crate::room::tests::request(crate::batch::Shape::Otel, name, rows, &[]);
        let logged = || -> u64 {
            fn under(dir: &std::path::Path) -> u64 {
                std::fs::read_dir(dir).unwrap().map(|entry| entry.unwrap()).map(|entry| if entry.path().is_dir() { under(&entry.path()) } else { entry.metadata().unwrap().len() }).sum()
            }
            under(&dir)
        };
        let before = logged();
        let (status, said) = send(request(140 << 10, 1 << 20)).unwrap_err();
        assert!(status == StatusCode::PAYLOAD_TOO_LARGE && said.starts_with("the request's rows come to more than 128 GiB together"), "{status}: {said}");
        // One that has more rows than it may is told that, and not looked at.
        assert_eq!(send(request(140 << 10, (1 << 20) + 1)), Err((StatusCode::PAYLOAD_TOO_LARGE, "more rows than a request may hold".to_string())));
        assert_eq!((metrics.requests.load(Relaxed), metrics.records_in.load(Relaxed), logged()), (0, 0, before));
        // As much said once and fewer rows, and as many rows under less.
        assert_eq!((send(request(17 << 10, 100)), send(request(17, 200_000))), (Ok(()), Ok(())));
        // One is not refused for what its count alone says it may be.
        assert_eq!(send(crate::room::tests::only_counted_large(crate::batch::Shape::Otel)), Ok(()));
        assert_eq!(metrics.records_in.load(Relaxed), 225_100);
        drop(shard);
        engine.shutdown().unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A request is held to a number of rows as it is to a number of bytes,
    /// and so is what a worker decodes at once: rows that say nothing are
    /// two bytes each of a request and a row of every column of a batch.
    #[test]
    fn a_request_of_more_rows_than_one_may_hold_is_refused_whole() {
        let (metrics, engine, _, shard) = begun(&["--sink", "null", "--no-wal", "--max-request-rows", "1000"]);
        // A thousand and one records of no bytes, in a request of some two thousand.
        let nothing = |rows: usize| {
            let mut records = Vec::new();
            for _ in 0..rows {
                crate::pb::put_bytes(&mut records, 2, &[]);
            }
            let (mut resource, mut request) = (Vec::new(), Vec::new());
            crate::pb::put_bytes(&mut resource, 2, &records);
            crate::pb::put_bytes(&mut request, 1, &resource);
            Bytes::from(request)
        };
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let send = |body: Bytes| rt.block_on(take(&shard, Addressed::logs(None), body.clone(), Encoding::Identity, body)).map(|_| ()).map_err(|Refusal(status, said)| (status, said.into_owned()));
        assert_eq!(send(nothing(1001)), Err((StatusCode::PAYLOAD_TOO_LARGE, "more rows than a request may hold".to_string())));
        assert_eq!((metrics.requests.load(Relaxed), metrics.records_in.load(Relaxed)), (0, 0));
        // As many as one may hold are taken, though they say nothing.
        assert_eq!(send(nothing(1000)), Ok(()));
        // And a segment goes to the workers at as many rows, whatever its
        // bytes: each of these three fills one, where all three are a
        // thousandth of the bytes a segment waits for.
        assert_eq!(send(nothing(1000)), Ok(()));
        assert_eq!(send(logs(1000)), Ok(()));
        // Fewer wait for more, or for the segment's age.
        assert_eq!((send(logs(400)), send(logs(400))), (Ok(()), Ok(())));
        rt.block_on(shard.seal_now());
        assert_eq!(metrics.records_in.load(Relaxed), 3800);
        drop(shard);
        engine.shutdown().unwrap();
        assert_eq!(metrics.segments.load(Relaxed), 4);
        assert_eq!(metrics.rows_decoded.load(Relaxed), 3800);
    }

    #[test]
    fn a_workspace_that_has_sent_what_it_may_is_told_to_send_again() {
        let dir = scratch("limits");
        std::fs::create_dir_all(&dir).unwrap();
        let (root, file) = (format!("file://{}", dir.join("root").display()), dir.join("limits.json"));
        std::fs::write(&file, r#"{"workspaces": {"acme": {"rows_per_second": 100}}}"#).unwrap();
        let (metrics, engine, tables, shard) = begun(&["--sink", "null", "--no-wal", "--tables-root", &root, "--new-tables", "--limits", file.to_str().unwrap()]);
        // As a request is taken: asked whether its workspace may send
        // before anything in it is read, and counted once it is taken.
        let send = |table: Option<&str>, workspace: Option<&str>, rows: usize| -> Result<(), u64> {
            let mut headers = HeaderMap::new();
            if let Some(table) = table {
                headers.insert(TABLE_HEADER, HeaderValue::from_str(table).unwrap());
            }
            if let Some(workspace) = workspace {
                headers.insert(WORKSPACE_HEADER, HeaderValue::from_str(workspace).unwrap());
            }
            let named = Named::of(&headers);
            if let Err(over) = may_send(&shard, &named, Signal::Logs) {
                let said = refused_limit(false, over);
                assert_eq!(said.status(), StatusCode::TOO_MANY_REQUESTS);
                return Err(said.headers()["retry-after"].to_str().unwrap().parse().unwrap());
            }
            let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            let taken = rt.block_on(take(&shard, named.addressed(Signal::Logs), logs(rows), Encoding::Identity, logs(rows)));
            assert!(taken.is_ok());
            Ok(())
        };
        // A second's worth is there to send, and a request is taken while
        // anything is left: this one takes ten seconds' worth, and owes nine.
        assert_eq!(send(Some("acme.logs"), None, 1000), Ok(()));
        // The workspace is refused in every table of it, however it is
        // named, and told how long until it has something left.
        assert_eq!(send(Some("acme.logs"), None, 1), Err(9));
        assert_eq!(send(Some("acme.more"), None, 1), Err(9));
        assert_eq!(send(None, Some("acme"), 1), Err(9));
        // Another is held to nothing, and neither is a request that names none.
        assert_eq!(send(Some("other.logs"), None, 5000), Ok(()));
        assert_eq!(send(Some("other.logs"), None, 5000), Ok(()));
        assert_eq!(send(None, None, 5000), Ok(()));
        assert_eq!((metrics.refused_limit.load(Relaxed), metrics.refused_full.load(Relaxed), metrics.requests.load(Relaxed), metrics.records_in.load(Relaxed)), (3, 0, 4, 16_000));
        // Counted for the workspace, and nothing refused was counted as taken.
        let mut text = String::new();
        taken_text(&tables.as_ref().unwrap().taken.lock().unwrap(), &mut text);
        shard.limited.as_ref().unwrap().refused_text(&mut text);
        assert!(text.contains("siglake_workspace_refused_limit{workspace=\"acme\"} 3\n"), "{text}");
        assert!(!text.contains("workspace_refused_limit{workspace=\"other\"}"), "{text}");
        assert!(text.contains("siglake_table_records_in{workspace=\"acme\",table=\"logs\"} 1000\n"), "{text}");
        // The file is changed, and the workspace is held to nothing.
        std::fs::write(&file, "{}").unwrap();
        std::thread::sleep(Duration::from_millis(2100));
        assert_eq!(send(Some("acme.logs"), None, 1), Ok(()));
        assert_eq!(send(Some("acme.logs"), None, 1), Ok(()));
        drop(shard);
        tables.unwrap().shutdown().unwrap();
        engine.shutdown().unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_request_sent_again_is_taken_once_and_known_after_a_restart() {
        let dir = scratch("once");
        let (root, wal) = (format!("file://{}", dir.join("root").display()), dir.join("wal"));
        let flags = ["--sink", "null", "--tables-root", &root, "--new-tables", "--wal-dir", wal.to_str().unwrap(), "--remember-requests", "600"];
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let header = |value: &str| HeaderValue::from_str(value).unwrap();
        // As a request is taken and answered: what became of it, and what its answer says.
        let send = |shard: &Arc<Shard>, table: &str, key: Option<&str>, body: Bytes| {
            let (table, key) = (header(table), key.map(header));
            let to = Addressed { signal: Signal::Logs, table: Some(&table), workspace: None, untold: None, key: key.as_ref() };
            let took = rt.block_on(take_sent(shard, to, body.clone(), Encoding::Identity, body)).map_err(|Refusal(status, _)| status).unwrap();
            (took, say(shard, took, &crate::repairs::Untold::default()))
        };
        let (first, other) = (logs(3), logs(5));
        {
            let (metrics, engine, tables, shard) = begun(&flags);
            assert_eq!(send(&shard, "acme.logs", None, first.clone()), (Took::Now, None));
            // The same bytes for the same table: answered as taken, told so, and not taken.
            assert_eq!(send(&shard, "acme.logs", None, first.clone()), (Took::Before, Some(TAKEN_BEFORE.to_string())));
            assert_eq!(send(&shard, "acme.logs", None, first.clone()).0, Took::Before);
            // Other bytes, and the same bytes for another table, are other requests.
            assert_eq!(send(&shard, "acme.logs", None, other.clone()).0, Took::Now);
            assert_eq!(send(&shard, "acme.more", None, first.clone()).0, Took::Now);
            // A sender that names its requests has the same bytes taken
            // under each name, and once under each.
            assert_eq!(send(&shard, "acme.logs", Some("a-1"), first.clone()).0, Took::Now);
            assert_eq!(send(&shard, "acme.logs", Some("a-2"), first.clone()).0, Took::Now);
            assert_eq!(send(&shard, "acme.logs", Some("a-1"), first.clone()).0, Took::Before);
            // Counted: five requests taken, three sent twice and their rows.
            let m = |counter: &AtomicU64| counter.load(Relaxed);
            assert_eq!((m(&metrics.requests), m(&metrics.records_in), m(&metrics.sent_twice), m(&metrics.sent_twice_rows)), (5, 17, 3, 9));
            assert_eq!(shard.seen.as_ref().unwrap().held(), 5);
            // The log has each request with its key behind it.
            let logged: u64 = [&first, &other, &first, &first, &first].iter().map(|body| (crate::wal::FRAME_HEADER + for_the_log(&shard, body).0.len() + 16) as u64).sum();
            assert_eq!(m(&metrics.wal_bytes), logged);
            // The server stops in order: what it took is committed, and its log let go.
            rt.block_on(shard.seal_now());
            drop(shard);
            tables.unwrap().shutdown().unwrap();
            engine.shutdown().unwrap();
        }
        // Sixteen bytes a request in the files beside each table's log, and the log's own files gone.
        let kept = |table: &str| std::fs::read_dir(wal.join("tables").join(table).join("seen")).map_or(0, |files| files.map(|file| file.unwrap().metadata().unwrap().len()).sum::<u64>());
        assert_eq!((kept("acme.logs"), kept("acme.more")), (4 * 16, 16));
        assert_eq!(std::fs::read_dir(wal.join("tables/acme.logs/shard-00")).unwrap().count(), 0);
        {
            // Another server on the same log knows them still, with the
            // table's first request and without one for it.
            let (metrics, engine, tables, shard) = begun(&flags);
            assert_eq!(send(&shard, "acme.logs", None, first.clone()), (Took::Before, Some(TAKEN_BEFORE.to_string())));
            assert_eq!(send(&shard, "acme.logs", Some("a-2"), first.clone()).0, Took::Before);
            assert_eq!(send(&shard, "acme.more", None, first.clone()).0, Took::Before);
            assert_eq!(send(&shard, "acme.more", None, other.clone()).0, Took::Now);
            assert_eq!((metrics.requests.load(Relaxed), metrics.sent_twice.load(Relaxed)), (1, 3));
            rt.block_on(shard.seal_now());
            drop(shard);
            tables.unwrap().shutdown().unwrap();
            engine.shutdown().unwrap();
        }
        {
            // What a server that was killed left in its log, with its key:
            // read back into the table when the server starts, and known.
            let key = crate::seen::key(crate::seen::seed(&crate::wal::log_name(&wal.join("tables/acme.logs")).unwrap()), &logs(7), None);
            let writer = WalWriter::spawn(wal.join("tables/acme.logs/shard-00"), 0, WalSync::Data, Arc::new(Metrics::default())).unwrap();
            writer.open_segment(0);
            let seq = writer.append(0, logs(7), Encoding::Identity, Some(key));
            rt.block_on(writer.wait_durable(seq)).unwrap();
            writer.close_segment(0);
        }
        let (metrics, engine, tables, shard) = begun(&flags);
        assert_eq!(metrics.records_in.load(Relaxed), 7);
        assert_eq!(send(&shard, "acme.logs", None, logs(7)).0, Took::Before);
        assert_eq!((metrics.records_in.load(Relaxed), metrics.sent_twice_rows.load(Relaxed)), (7, 7));
        // A server told to remember nothing takes a request as often as it is sent.
        rt.block_on(shard.seal_now());
        drop(shard);
        tables.unwrap().shutdown().unwrap();
        engine.shutdown().unwrap();
        let (metrics, engine, tables, shard) = begun(&["--sink", "null", "--tables-root", &root, "--new-tables", "--wal-dir", wal.to_str().unwrap()]);
        assert!(shard.seen.is_none());
        assert_eq!(send(&shard, "acme.logs", None, first.clone()).0, Took::Now);
        assert_eq!(send(&shard, "acme.logs", None, first.clone()).0, Took::Now);
        assert_eq!((metrics.requests.load(Relaxed), metrics.sent_twice.load(Relaxed)), (2, 0));
        rt.block_on(shard.seal_now());
        drop(shard);
        tables.unwrap().shutdown().unwrap();
        engine.shutdown().unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A server with a log whose table is kept in a catalog, started again and
    /// again on that log.
    struct Restarts {
        dir: PathBuf,
        url: String,
        catalog: Arc<crate::catalog::Catalog>,
        name: crate::catalog::TableName,
        rt: tokio::runtime::Runtime,
    }

    struct Started {
        engine: Engine,
        tables: Option<Arc<Tables>>,
        shard: Arc<Shard>,
        /// The rows it read back from the log.
        read_back: u64,
    }

    impl Started {
        /// Nothing of it does anything from here on, as nothing of a killed
        /// program does. It is not let go of, which would end it in order.
        fn killed(self) {
            std::mem::forget(self);
        }
    }

    /// The line that a server told to go on said each time it met another's
    /// record, of a table by where it is.
    fn went_past(url: &str) -> Vec<String> {
        crate::iceberg::tests::WENT_PAST.lock().unwrap().iter().filter(|(of, _)| of == url).map(|(_, said)| said.clone()).collect()
    }

    impl Restarts {
        fn new(name: &str) -> Restarts {
            Restarts::kept_by(name, crate::catalog::Catalog::memory())
        }

        fn kept_by(name: &str, catalog: Arc<crate::catalog::Catalog>) -> Restarts {
            let dir = scratch(name);
            std::fs::create_dir_all(dir.join("table")).unwrap();
            let url = format!("file://{}", dir.join("table").canonicalize().unwrap().display());
            let name = crate::catalog::TableName { namespace: "tests".to_string(), table: name.to_string() };
            let table = Restarts { dir, url, catalog, name, rt: tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap() };
            table.next_asks(table.catalog.clone());
            table
        }

        /// The servers that start from here on ask `catalog` for the table.
        fn next_asks(&self, catalog: Arc<crate::catalog::Catalog>) {
            let mut kept = crate::sink::KEPT_IN.lock().unwrap();
            kept.retain(|(of, ..)| *of != self.url);
            kept.push((self.url.clone(), catalog, self.name.clone()));
        }

        fn start_with(&self, log: &str, flags: &[&str]) -> Started {
            let wal = self.dir.join(log);
            let (metrics, engine, tables, shard) = begun(&[&["--sink", &self.url, "--wal-dir", wal.to_str().unwrap()], flags].concat());
            Started { engine, tables, shard, read_back: metrics.records_in.load(Relaxed) }
        }

        fn start_on(&self, log: &str) -> Started {
            self.start_with(log, &[])
        }

        /// A server that does not start, and why.
        fn refused(&self) -> String {
            use clap::Parser;
            let wal = self.dir.join("wal");
            let asked = Asked::parse_from(["serve", "--ingest-threads", "1", "--workers", "2", "--sink", &self.url, "--wal-dir", wal.to_str().unwrap()]);
            begin(&asked.serve, &Arc::new(Metrics::default())).err().map(|err| format!("{err:#}")).expect("it starts")
        }

        fn start(&self) -> Started {
            self.start_on("wal")
        }

        /// A request of so many rows is answered as taken.
        fn send(&self, to: &Started, rows: usize) {
            self.rt.block_on(async {
                let addressed = Addressed { signal: Signal::Logs, table: None, workspace: None, untold: None, key: None };
                assert!(take(&to.shard, addressed, logs(rows), Encoding::Identity, logs(rows)).await.is_ok(), "the request is answered as taken");
                to.shard.seal_now().await;
            });
        }

        /// A request of seven rows is answered as taken, and the server is
        /// killed while its commit of what it has waits for the catalog's
        /// answer, which is lost.
        fn send_and_kill(&self, server: Started, answer: Arc<crate::catalog::LostAnswer>) {
            self.send(&server, 7);
            self.rt.block_on(async { tokio::time::timeout(Duration::from_secs(60), answer.done()).await.expect("the rows are committed") });
            server.killed();
            std::mem::forget(answer);
        }

        /// What the table holds: its rows, and in how many files.
        fn held(&self) -> (u64, usize) {
            let store = crate::sink::Store::open(&SinkSpec::Local(self.dir.join("table")), "us-west-2").unwrap().unwrap();
            let held = self.rt.block_on(crate::iceberg::read_snapshot_from_manifests(&store, crate::batch::Shape::Otel)).unwrap().unwrap();
            (held.rows, held.files.len())
        }

        /// Until the table holds so many rows.
        fn holds(&self, rows: u64) {
            let (before, from) = (self.stopped().len(), Instant::now());
            while self.held().0 != rows {
                assert_eq!(self.stopped()[before..], [] as [String; 0], "a server stops of itself");
                assert!(from.elapsed() < Duration::from_secs(60), "the table holds {:?} rows in files, and is to hold {rows}", self.held());
                std::thread::sleep(Duration::from_millis(20));
            }
        }

        /// What the servers of this table that stopped have said.
        fn stopped(&self) -> Vec<String> {
            crate::commit::tests::STOPPED.lock().unwrap().iter().filter(|(of, _)| *of == self.url).map(|(_, said)| said.clone()).collect()
        }

        /// The server stops, of itself, as the `nth` of this table's to do so,
        /// and says whose record it takes that for which it stops for.
        fn stops(&self, server: Started, nth: usize, whose: Whose) {
            let from = Instant::now();
            while self.stopped().len() < nth {
                assert!(from.elapsed() < Duration::from_secs(60), "the server goes on, and the table holds {:?}", self.held());
                std::thread::sleep(Duration::from_millis(20));
            }
            let said = self.stopped();
            assert!(said.len() == nth && said[nth - 1].contains(" bears another record of the log ") && said[nth - 1].contains(whose.words()), "{said:?}");
            server.killed();
        }

        /// The server is stopped in order, and has not stopped of itself
        /// before that is done: here it would never be. What was committed
        /// has left the log.
        fn ends_on(&self, server: Started, log: &str) {
            let before = self.stopped().len();
            self.rt.block_on(server.shard.seal_now());
            drop((server.shard, server.tables));
            let engine = server.engine;
            let done = std::thread::spawn(move || engine.shutdown().map_err(|err| format!("{err:#}")));
            while !done.is_finished() {
                assert_eq!(self.stopped()[before..], [] as [String; 0], "the server stops of itself");
                std::thread::sleep(Duration::from_millis(5));
            }
            done.join().unwrap().unwrap();
            assert_eq!(std::fs::read_dir(self.dir.join(log).join("shard-00")).unwrap().count(), 0);
        }

        fn ends(&self, server: Started) {
            self.ends_on(server, "wal")
        }

        fn over(self) {
            crate::sink::KEPT_IN.lock().unwrap().retain(|(of, ..)| *of != self.url);
            std::fs::remove_dir_all(&self.dir).unwrap();
        }
    }

    /// The other ends that a server makes of itself, each in a process of its
    /// own, which is this test run again with a word to say so: its log cannot
    /// be written, a batch cannot be, or a commit waits for a log whose writer
    /// has gone. Each is an exit with status 1 and no signal, at once: of the
    /// five rows sent then none is in the table, and they are answered as
    /// taken only where the log has them, from which the next start reads
    /// them.
    #[test]
    fn a_server_that_cannot_write_its_log_or_a_batch_ends_with_a_status_and_does_nothing_more() {
        use std::os::unix::process::ExitStatusExt;
        const ENDS: &str = "SIGLAKE_TEST_ENDS_AT";
        let start = |dir: &std::path::Path| {
            let (url, wal) = (format!("file://{}", dir.join("table").display()), dir.join("wal"));
            begun(&["--sink", &url, "--wal-dir", wal.to_str().unwrap()])
        };
        let holds = |dir: &std::path::Path, rows: u64| until("the rows are in the table", || rows_at(&dir.join("table")) == Some(rows));
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let send = |shard: &Arc<Shard>, rows: usize| {
            rt.block_on(async {
                if take(shard, Addressed::logs(None), logs(rows), Encoding::Identity, logs(rows)).await.is_ok() {
                    println!("{rows} rows are answered as taken");
                }
                shard.seal_now().await;
            })
        };
        if let Some(told) = std::env::var_os(ENDS) {
            let (what, dir) = told.to_str().unwrap().split_once(' ').unwrap();
            let dir = std::path::Path::new(dir);
            let (_, _engine, _tables, shard) = start(dir);
            send(&shard, 7);
            holds(dir, 7);
            match what {
                "log" => std::fs::remove_dir_all(dir.join("wal/shard-00")).unwrap(),
                "batch" => crate::pipeline::tests::FAILS.store(true, Relaxed),
                _ => shard.own.wal.as_ref().unwrap().leave(),
            }
            send(&shard, 5);
            std::thread::sleep(Duration::from_secs(30));
            println!("the server goes on");
            return;
        }
        for (what, says, taken) in [("log", "wal writer 0 failed: create ", false), ("batch", "flush failed: no batch can be written", true), ("commit", "commit not made: the log's writer ended before", false)] {
            let dir = scratch(&format!("ends-{what}"));
            std::fs::create_dir_all(dir.join("table")).unwrap();
            let this = std::env::current_exe().unwrap();
            let ended = std::process::Command::new(this)
                .args(["--exact", "server::tests::a_server_that_cannot_write_its_log_or_a_batch_ends_with_a_status_and_does_nothing_more", "--nocapture"])
                .env(ENDS, format!("{what} {}", dir.display()))
                .env_remove("SIGLAKE_TEST_CATALOG")
                .output()
                .unwrap();
            let said = format!("{}{}", String::from_utf8_lossy(&ended.stdout), String::from_utf8_lossy(&ended.stderr));
            assert_eq!((ended.status.code(), ended.status.signal(), ended.status.core_dumped()), (Some(1), None, false), "{what}: {said}");
            assert!(said.contains(says) && said.contains("7 rows are answered as taken") && !said.contains("the server goes on"), "{what}: {said}");
            assert_eq!(said.contains("5 rows are answered as taken"), taken, "{what}: {said}");
            holds(&dir, 7);
            // The next server has the rows that were answered for, and no others.
            let (metrics, engine, tables, shard) = start(&dir);
            assert_eq!(metrics.records_in.load(Relaxed), if taken { 5 } else { 0 }, "{what}");
            drop((shard, tables));
            engine.shutdown().unwrap();
            holds(&dir, if taken { 12 } else { 7 });
            std::fs::remove_dir_all(&dir).unwrap();
        }
    }

    /// A server that is killed with a commit out leaves its rows in the table
    /// once, where that commit had been made before the next start looked,
    /// which then reads nothing back, and where it never is. The next server
    /// goes on in both cases, and so does one after a stop in order.
    #[test]
    fn a_server_killed_with_a_commit_out_leaves_its_rows_in_the_table_once() {
        use crate::catalog::Fate;
        for (fate, read_back) in [(Fate::Done, 0), (Fate::NotDone, 7)] {
            let table = Restarts::new("killed");
            table.send_and_kill(table.start(), table.catalog.lose_an_answer(fate));
            let next = table.start();
            assert_eq!(next.read_back, read_back);
            table.send(&next, 5);
            table.ends(next);
            assert_eq!(table.held().0, 12);
            let last = table.start();
            assert_eq!(last.read_back, 0);
            table.send(&last, 3);
            table.ends(last);
            assert_eq!((table.held().0, table.stopped()), (15, Vec::new()));
            table.over();
        }
    }

    /// And where it waits in the catalog's database, as behind another's lock
    /// on the table's row, and is made there after the next start has asked
    /// the table what of the log it holds. That one has read the rows back
    /// and loses its turn to the commit that waited: it does not commit them
    /// on top of it, it stops, and what it took meanwhile is in the log. The
    /// start after it reads back that alone.
    #[test]
    fn a_commit_that_outlives_its_server_leaves_its_rows_in_the_table_once() {
        let table = Restarts::new("outlived");
        table.send_and_kill(table.start(), table.catalog.lose_an_answer(crate::catalog::Fate::Late));
        let next = table.start();
        assert_eq!(next.read_back, 7);
        table.send(&next, 5);
        table.stops(next, 1, Whose::Killeds);
        assert_eq!(table.held(), (7, 1));
        let last = table.start();
        assert_eq!(last.read_back, 5);
        table.ends(last);
        assert_eq!((table.held().0, table.stopped().len()), (12, 1));
        table.over();
    }

    /// With `--wal-stop-at-another-record=false` it does not stop, and what
    /// came of that commit before 1.0.5 comes of it: the rows are in the
    /// table twice. It says so with the line that it would have stopped with
    /// and goes on, and with its own next commit nothing is another's.
    #[test]
    fn a_server_told_to_go_on_past_a_commit_that_outlived_another_puts_its_rows_in_twice() {
        let table = Restarts::new("goes-on");
        table.send_and_kill(table.start(), table.catalog.lose_an_answer(crate::catalog::Fate::Late));
        let before = crate::iceberg::past_another_record();
        let next = table.start_with("wal", &["--wal-stop-at-another-record=false"]);
        assert_eq!(next.read_back, 7);
        table.send(&next, 5);
        table.holds(19);
        table.send(&next, 3);
        table.ends(next);
        assert_eq!((table.held().0, table.stopped()), (22, Vec::new()));
        let said = went_past(&table.url);
        assert!(crate::iceberg::past_another_record() > before && said.len() == 1, "{said:?}");
        for part in [" bears another record of the log ", Whose::Killeds.words(), "are put in all the same, as --wal-stop-at-another-record=false says: they may then be there twice"] {
            assert!(said[0].contains(part), "{part:?} is not in {said:?}");
        }
        assert!(!said[0].contains("the server stops"), "{said:?}");
        let last = table.start();
        assert_eq!(last.read_back, 0);
        table.ends(last);
        assert_eq!((table.held().0, table.stopped()), (22, Vec::new()));
        table.over();
    }

    /// Two servers that run under one log's name, both told to go on: each
    /// finds the other's record at each turn, neither stops, and every row
    /// is there once, since neither has taken the other's.
    #[test]
    fn two_servers_under_one_logs_name_go_on_where_they_are_told_to() {
        let table = Restarts::new("goes-on-beside");
        table.ends(table.start());
        copy_dir(&table.dir.join("wal"), &table.dir.join("copy"));
        let going_on = |log: &str| table.start_with(log, &["--wal-stop-at-another-record=false"]);
        let (one, other) = (going_on("wal"), going_on("copy"));
        for (n, (to, rows)) in [(&one, 7), (&other, 5), (&one, 3), (&other, 2)].into_iter().enumerate() {
            table.send(to, rows);
            table.holds([7, 12, 15, 17][n]);
        }
        table.ends(one);
        table.ends_on(other, "copy");
        let said = went_past(&table.url);
        assert_eq!((table.held().0, table.stopped(), said.len()), (17, Vec::new(), 3));
        assert!(said.iter().all(|said| said.contains(Whose::Anothers.words())), "{said:?}");
        table.over();
    }

    /// A server whose table goes from the catalog under it ends at its next
    /// commit and says that. No start makes the table anew over the files:
    /// each is refused, with rows in the log and without, and what was taken
    /// is where it was. Once the catalog is told where the table is, all of
    /// it is there, once.
    #[test]
    fn a_server_does_not_start_over_a_table_that_its_catalog_no_longer_has() {
        let table = Restarts::new("goes-from-the-catalog");
        let first = table.start();
        for (rows, all) in [(7, 7), (5, 12), (3, 15)] {
            table.send(&first, rows);
            table.holds(all);
        }
        let at = table.rt.block_on(table.catalog.current(&table.name)).unwrap().unwrap();
        assert!(table.rt.block_on(table.catalog.forget(&table.name)).unwrap());
        table.send(&first, 2);
        until("the server ends", || table.stopped().len() == 1);
        assert!(table.stopped()[0].contains("no longer has the table tests.goes-from-the-catalog, which this program had at version 4: nothing is committed to it"), "{:?}", table.stopped());
        first.killed();

        let under = || crate::iceberg::tests::all_under(&table.dir.join("table"));
        let before = under();
        for _ in 0..2 {
            let said = table.refused();
            for part in ["has no table tests.goes-from-the-catalog, and the files of one lie at ", "The newest version there is 4, with 15 rows", &format!("siglake catalog point tests.goes-from-the-catalog {at}. ")] {
                assert!(said.contains(part), "{part:?} is not in {said:?}");
            }
        }
        assert!(under() == before, "a start that was refused changed something at the table's place");
        table.rt.block_on(crate::catalog::point(&table.catalog, &table.name, &at, "us-west-2")).unwrap();
        let next = table.start();
        assert_eq!(next.read_back, 2);
        table.ends(next);
        assert_eq!((table.held().0, table.stopped().len()), (17, 1));

        // The same with nothing in the log.
        assert!(table.rt.block_on(table.catalog.forget(&table.name)).unwrap());
        assert!(table.refused().contains("The newest version there is 5, with 17 rows"));
        // And where somebody means another table it is made.
        let anew = table.start_with("wal", &["--make-over-old-files"]);
        table.send(&anew, 4);
        table.ends(anew);
        assert_eq!(table.held().0, 4);
        table.over();
    }

    /// So with a server of several tables, whether requests make tables or
    /// not. One with rows in the log of such a table does not start, as with
    /// any table whose log it cannot read back. One without starts, answers
    /// requests for that table 503, so that its senders keep the rows and
    /// send again, and says why once a minute and not at each; the other
    /// tables are written.
    #[test]
    fn requests_for_a_table_that_its_catalog_no_longer_has_are_not_told_that_there_is_none() {
        let several = Several::new("gone_from_one", &["lost", "kept"]);
        let catalogs = [crate::catalog::Catalog::memory(), crate::catalog::Catalog::memory()];
        several.next_ask(&catalogs);
        let wal = several.dir.join("wal");
        let first = several.start();
        several.send(&first, 0, 7);
        several.send(&first, 1, 5);
        several.ends(first);
        let (name, lost) = (several.names[0].to_string(), several.place(0));
        let at = several.rt.block_on(catalogs[0].current(&several.names[0])).unwrap().unwrap();
        assert!(several.rt.block_on(catalogs[0].forget(&several.names[0])).unwrap());
        let said = || SAID_OF_UNOPENED.lock().unwrap().iter().filter(|(dir, _)| *dir == wal).map(|(_, said)| said.clone()).collect::<Vec<_>>();
        let mut lines = 0;
        let mut shut = |makes: bool, why: &str| {
            let before = crate::iceberg::tests::all_under(&several.dir.join("root/gone_from_one/lost"));
            let flags = ["--sink", "null", "--tables-root", &several.root, "--wal-dir", wal.to_str().unwrap(), "--new-tables"];
            let (_, engine, tables, shard) = begun(&flags[..flags.len() - usize::from(!makes)]);
            let server = Started { engine, tables, shard, read_back: 0 };
            for _ in 0..3 {
                assert_eq!(give(&server.shard, &[(Some(&name), 2), (Some("gone_from_one.kept"), 1)]), vec![Err(StatusCode::SERVICE_UNAVAILABLE), Ok(())], "requests make tables: {makes}");
                // Asked again, as after some seconds.
                server.tables.as_ref().unwrap().asked.lock().unwrap().values_mut().for_each(|(_, at)| *at -= Duration::from_secs(6));
            }
            lines += 1;
            assert_eq!(said().len(), lines, "{:?}", said());
            assert!(said()[lines - 1].starts_with(&format!("the table {name} is not opened, and requests for it are answered 503: the catalog at memory {why}")), "{:?}", said());
            assert!(crate::iceberg::tests::all_under(&several.dir.join("root/gone_from_one/lost")) == before);
            several.ends(server);
        };
        for makes in [true, false] {
            shut(makes, &format!("has no table {name}, and the files of one lie at {}", lost.url));
        }

        // Had back, it is written by a server at work. Killed with rows of it
        // in the log and gone from the catalog again, that one's next start is
        // refused; and with it back, the rows are read from there.
        several.rt.block_on(crate::catalog::point(&catalogs[0], &several.names[0], &at, "us-west-2")).unwrap();
        let answer = catalogs[0].lose_an_answer(crate::catalog::Fate::NotDone);
        let server = several.start();
        several.send(&server, 0, 4);
        several.rt.block_on(async { tokio::time::timeout(Duration::from_secs(60), answer.done()).await.expect("the rows are committed") });
        server.killed();
        std::mem::forget(answer);
        assert!(several.rt.block_on(catalogs[0].forget(&several.names[0])).unwrap());
        let refused = {
            use clap::Parser;
            let asked = Asked::parse_from(["serve", "--ingest-threads", "1", "--workers", "2", "--sink", "null", "--tables-root", &several.root, "--wal-dir", wal.to_str().unwrap()]);
            begin(&asked.serve, &Arc::new(Metrics::default())).err().map(|err| format!("{err:#}")).expect("it starts")
        };
        assert!(refused.starts_with(&format!("opening the table {name}: the catalog at memory has no table {name}, and the files of one lie at ")), "{refused}");
        several.rt.block_on(crate::catalog::point(&catalogs[0], &several.names[0], &at, "us-west-2")).unwrap();
        let last = several.start();
        assert_eq!(last.read_back, 4);
        several.ends(last);
        assert_eq!((several.held(0, &catalogs[0]), several.held(1, &catalogs[1])), (11, 11));

        // And so where the catalog has it under another name.
        let called = crate::catalog::TableName { table: "called".to_string(), ..several.names[0].clone() };
        let now = several.rt.block_on(catalogs[0].current(&several.names[0])).unwrap().unwrap();
        let has = |name: &crate::catalog::TableName, not: &crate::catalog::TableName| {
            assert!(several.rt.block_on(catalogs[0].forget(not)).unwrap());
            assert!(several.rt.block_on(catalogs[0].swap(name, None, &now)).unwrap());
        };
        has(&called, &several.names[0]);
        for makes in [true, false] {
            shut(makes, &format!("has the table at {} as {called}: no table {name} is made over it", lost.url));
        }
        has(&several.names[0], &called);

        // And so where the catalog names an older version of it than was made.
        let newest = several.rt.block_on(catalogs[0].current(&several.names[0])).unwrap().unwrap();
        assert!(several.rt.block_on(catalogs[0].swap(&several.names[0], Some(&newest), &at)).unwrap());
        for makes in [true, false] {
            shut(makes, &format!("names version 2 of the table {name}, and version 3 was made, with 11 rows"));
        }
        several.rt.block_on(crate::catalog::point(&catalogs[0], &several.names[0], &newest, "us-west-2")).unwrap();

        // `siglake create-table` makes none there either, unless it is told to.
        assert!(several.rt.block_on(catalogs[0].forget(&several.names[0])).unwrap());
        let make = |flags: &[&str]| {
            use clap::Parser;
            let asked = AskedToMake::parse_from(["make-table", &name, "--tables-root", &several.root].iter().chain(flags)).make;
            // It waits for every name of the process that is put off, a test's among them that counts such waits.
            let _one = crate::sink::one_at_a_time().blocking_lock();
            make_table(&several.names[0], &asked.tables_root, asked.engine)
        };
        assert!(make(&[]).unwrap_err().is::<crate::iceberg::NotInCatalog>());
        assert!(make(&["--make-over-old-files", "--go-on-from-older-version"]).unwrap_err().to_string().starts_with("--go-on-from-older-version is for the start of the server that writes the table"));
        // It is told so for the one table: a server of several, which would be told so for each that is lost, does not start.
        let refused = {
            use clap::Parser;
            let asked = Asked::parse_from(["serve", "--ingest-threads", "1", "--workers", "2", "--sink", "null", "--tables-root", &several.root, "--wal-dir", wal.to_str().unwrap(), "--make-over-old-files"]);
            begin(&asked.serve, &Arc::new(Metrics::default())).err().map(|err| format!("{err:#}")).expect("it starts")
        };
        assert!(refused.starts_with("--make-over-old-files is for one table, and this server has none of its own: take it out of the server's settings"), "{refused}");
        let refused = {
            use clap::Parser;
            let asked = AskedForAWorkspace::parse_from(["make-workspace", "gone_from_one", "--tables-root", &several.root, "--make-over-old-files"]).make;
            format!("{:#}", run_make_workspace(asked).unwrap_err())
        };
        assert!(refused.starts_with("--make-over-old-files is for one table: give it to siglake create-table"), "{refused}");
        assert_eq!(make(&["--make-over-old-files"]).unwrap()["made"], serde_json::json!(true));
        assert_eq!(several.held(0, &catalogs[0]), 0);
        several.over();
    }

    /// A server may have a table of its own beside those that requests name.
    /// Where the catalog has lost both, a start that is told to makes its own
    /// anew over the old one's files, and none of the others.
    #[test]
    fn a_servers_own_table_is_made_anew_and_none_that_requests_name() {
        use crate::catalog::{Catalog, TableName};
        let several = Several::new("own_beside", &["lost"]);
        let (named, own) = (Catalog::memory(), Catalog::memory());
        several.next_ask(&[named.clone()]);
        let (name, url) = (TableName { namespace: "default".to_string(), table: "own".to_string() }, format!("file://{}", several.dir.join("own").display()));
        crate::sink::KEPT_IN.lock().unwrap().push((url.clone(), own.clone(), name.clone()));
        let (wal, lost) = (several.dir.join("wal"), several.names[0].to_string());
        let flags = ["--sink", &url, "--tables-root", &several.root, "--new-tables", "--wal-dir", wal.to_str().unwrap(), "--make-over-old-files"];
        let start = |flags: &[&str]| {
            let (_, engine, tables, shard) = begun(flags);
            Started { engine, tables, shard, read_back: 0 }
        };
        let server = start(&flags[..7]);
        assert_eq!(give(&server.shard, &[(None, 3), (Some(&lost), 7)]), vec![Ok(()), Ok(())]);
        several.ends(server);
        let rows = || {
            let store = crate::sink::Store::open(&url.parse().unwrap(), "us-west-2").unwrap().unwrap().in_catalog(own.clone(), name.clone());
            several.rt.block_on(crate::iceberg::read_snapshot_from_manifests(&store, crate::batch::Shape::Otel)).unwrap().map_or(0, |held| held.rows)
        };
        assert_eq!((rows(), several.held(0, &named)), (3, 7));
        assert!(several.rt.block_on(own.forget(&name)).unwrap() && several.rt.block_on(named.forget(&several.names[0])).unwrap());
        let server = start(&flags);
        assert_eq!(give(&server.shard, &[(None, 2), (Some(&lost), 1)]), vec![Ok(()), Err(StatusCode::SERVICE_UNAVAILABLE)]);
        several.ends(server);
        assert_eq!(rows(), 2);
        assert!(several.rt.block_on(named.current(&several.names[0])).unwrap().is_none());
        crate::sink::KEPT_IN.lock().unwrap().retain(|(of, ..)| *of != url);
        several.over();
    }

    /// A table that is set back is not closed for want of requests: what its
    /// log holds goes into it once the catalog names the later version again,
    /// though no request has named it since. Then it is closed as any other.
    #[test]
    fn a_table_that_is_set_back_is_not_closed_for_want_of_requests() {
        let several = Several::new("quiet_set_back", &["back", "other"]);
        let catalogs = [crate::catalog::Catalog::memory(), crate::catalog::Catalog::memory()];
        several.next_ask(&catalogs);
        let wal = several.dir.join("wal");
        let (metrics, engine, tables, shard) = begun(&["--sink", "null", "--tables-root", &several.root, "--new-tables", "--wal-dir", wal.to_str().unwrap(), "--table-idle-secs", "2"]);
        let server = Started { engine, tables, shard, read_back: 0 };
        let named = || several.rt.block_on(catalogs[0].current(&several.names[0])).unwrap().unwrap();
        several.send(&server, 0, 7);
        until("the 7 rows are committed", || several.held(0, &catalogs[0]) == 7);
        let before = named();
        several.send(&server, 0, 5);
        until("the 5 rows are committed", || several.held(0, &catalogs[0]) == 12);
        let at = named();
        assert!(several.rt.block_on(catalogs[0].swap(&several.names[0], Some(&at), &before)).unwrap());
        several.send(&server, 0, 3);
        several.send(&server, 1, 1);
        assert_eq!(closed(&metrics, 1), 1, "the other table is closed");
        // This one would have been by now, twice over.
        std::thread::sleep(Duration::from_secs(4));
        assert_eq!((metrics.tables_closed.load(Relaxed), metrics.tables_open.load(Relaxed), several.held(0, &catalogs[0])), (1, 1, 7));
        assert!(several.rt.block_on(catalogs[0].swap(&several.names[0], Some(&before), &at)).unwrap());
        until("the 3 rows are committed", || several.held(0, &catalogs[0]) == 15);
        assert_eq!(closed(&metrics, 2), 2);
        several.ends(server);
        several.over();
    }

    /// The same in a real database, where `SIGLAKE_TEST_CATALOG` names one:
    /// another session holds the table's row while the server commits, the
    /// server's connection is closed as a killed program's is, and the next
    /// has read the log and waits for the row as well when it is let go of.
    #[test]
    fn a_commit_that_waits_in_the_database_when_its_server_is_killed_leaves_its_rows_once() {
        let Some(url) = std::env::var("SIGLAKE_TEST_CATALOG").ok().filter(|url| !url.trim().is_empty()) else { return };
        a_server_is_killed_while_its_row_is_held(&url, Duration::ZERO);
    }

    /// And where a statement waits there no longer than it may: the killed
    /// server's is ended before the row is let go of, so that it is never
    /// made. The next server waits for the row with the rows it read back,
    /// commits them when it has it, and has nothing to stop for.
    #[test]
    fn a_commit_that_was_ended_in_the_database_after_its_server_was_killed_is_not_made() {
        let Some(url) = std::env::var("SIGLAKE_TEST_CATALOG").ok().filter(|url| !url.trim().is_empty()) else { return };
        a_server_is_killed_while_its_row_is_held(&url, crate::catalog::LOCK_WAIT);
    }

    fn a_server_is_killed_while_its_row_is_held(url: &str, lock_wait: Duration) {
        use crate::catalog::Catalog;
        use crate::iceberg::tests::{session, Way};
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
        let way = rt.block_on(Way::to(url.trim()));
        // The servers' sessions are told from other tests' by their name.
        let run = format!("waits_{}", uuid::Uuid::now_v7().simple());
        let named = |url: &str| Catalog::postgres_waiting(&format!("{url}{}application_name={run}", if url.contains('?') { '&' } else { '?' }), lock_wait);
        let others = named(url.trim());
        let table = Restarts::kept_by(&run, named(&way.url));
        let first = table.start();

        // What a session sees of the others stands still in a transaction:
        // another than the holder looks at who waits for the row.
        let (holder, looker) = rt.block_on(async { (session(url.trim()).await, session(url.trim()).await) });
        rt.block_on(async {
            holder.batch_execute("BEGIN").await.unwrap();
            assert_eq!(holder.query("SELECT 1 FROM iceberg_tables WHERE table_namespace = $1 AND table_name = $2 FOR UPDATE", &[&table.name.namespace, &table.name.table]).await.unwrap().len(), 1);
        });
        let wait = |so_many: i64| {
            let from = Instant::now();
            let question = "SELECT count(*) FROM pg_stat_activity WHERE cardinality(pg_blocking_pids(pid)) > 0 AND application_name = $1";
            while rt.block_on(async { looker.query_one(question, &[&run]).await.unwrap().get::<_, i64>(0) }) < so_many {
                assert!(from.elapsed() < Duration::from_secs(4), "{so_many} commits wait for the row");
                std::thread::sleep(Duration::from_millis(20));
            }
        };
        table.send(&first, 7);
        wait(1);
        way.shut();
        first.killed();

        table.next_asks(others.clone());
        let next = table.start();
        assert_eq!(next.read_back, 7);
        if lock_wait.is_zero() {
            wait(2);
            rt.block_on(holder.batch_execute("ROLLBACK")).unwrap();
            table.stops(next, 1, Whose::Killeds);
            assert_eq!(table.held(), (7, 1));
        } else {
            // Of the killed server nothing waits any more by then, and what
            // the next one sends has waited out its time as well.
            std::thread::sleep(lock_wait * 2);
            assert_eq!(table.held(), (0, 0));
            rt.block_on(holder.batch_execute("ROLLBACK")).unwrap();
            table.holds(7);
            table.ends(next);
        }
        let last = table.start();
        assert_eq!(last.read_back, 0);
        table.send(&last, 5);
        table.ends(last);
        assert_eq!((table.held().0, table.stopped().len()), (12, usize::from(lock_wait.is_zero())));
        assert!(rt.block_on(others.forget(&table.name)).unwrap());
        table.over();
    }

    /// A server that starts with rows in its log while something has all of
    /// the catalog locked, for longer than a statement waits there, waits for
    /// it, and commits them when it is let go of.
    #[test]
    fn a_server_that_starts_while_the_catalog_is_locked_waits_for_it() {
        use crate::catalog::tests::{drop_database, own_database};
        let Some(url) = std::env::var("SIGLAKE_TEST_CATALOG").ok().filter(|url| !url.trim().is_empty()) else { return };
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
        let own = rt.block_on(own_database(url.trim()));
        let table = Restarts::kept_by("locked", crate::catalog::Catalog::postgres(&own));
        table.ends(table.start());
        let from = rt.block_on(async {
            let holder = crate::iceberg::tests::session(&own).await;
            holder.batch_execute("BEGIN; LOCK TABLE iceberg_tables IN ACCESS EXCLUSIVE MODE").await.unwrap();
            tokio::spawn(async move {
                tokio::time::sleep(crate::catalog::LOCK_WAIT * 5 / 2).await;
                holder.batch_execute("ROLLBACK").await.unwrap();
            });
            Instant::now()
        });
        // A catalog with no connection yet, as a program that has just been
        // started has. Over the first start's connection the program does not
        // ask what it asks as it connects, which is where the lock is met.
        table.next_asks(table.catalog.another());
        let server = table.start();
        assert!(from.elapsed() > crate::catalog::LOCK_WAIT * 2, "{:?}", from.elapsed());
        table.send(&server, 7);
        table.ends(server);
        assert_eq!((table.held().0, table.stopped().len()), (7, 0));
        table.over();
        rt.block_on(drop_database(url.trim(), &own));
    }

    /// A server of several tables does not wait so with the opening of one.
    /// Something has the changes of the catalog locked and not its questions,
    /// as the making of an index has: a request for a new table is told to
    /// send again once a statement has waited as long as it may, one for a
    /// table that is open is answered meanwhile, and a server that is told to
    /// stop with such a request under way ends.
    #[test]
    fn a_server_of_several_tables_goes_on_while_the_catalog_takes_no_new_one() {
        use crate::catalog::tests::{drop_database, own_database};
        use crate::catalog::LOCK_WAIT;
        use crate::iceberg::tests::session;
        use std::io::{Read, Write};
        let Some(url) = std::env::var("SIGLAKE_TEST_CATALOG").ok().filter(|url| !url.trim().is_empty()) else { return };
        let server = Several::new("takes_no_new", &["open", "new", "newer"]);
        let own = server.rt.block_on(own_database(url.trim()));
        let catalog = crate::catalog::Catalog::postgres(&own);
        server.next_ask(&[catalog.clone(), catalog.clone(), catalog.clone()]);
        let started = server.start();
        server.send(&started, 0, 1);
        until("the table is made", || server.held(0, &catalog) == 1);

        // Requests over connections of their own to the server's one ingest
        // thread: the status each is answered with, and after how long.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let (conns, taken) = mpsc::unbounded_channel();
        let ingests = ingest_thread(0, started.shard.clone(), taken).unwrap();
        let asks = |table: usize, rows: usize| {
            let mut sender = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
            let (stream, _) = listener.accept().unwrap();
            stream.set_nonblocking(true).unwrap();
            conns.send(stream).unwrap();
            let (name, body, from) = (server.names[table].to_string(), logs(rows), Instant::now());
            std::thread::spawn(move || {
                write!(sender, "POST /v1/logs HTTP/1.1\r\nhost: here\r\n{TABLE_HEADER}: {name}\r\ncontent-type: application/x-protobuf\r\ncontent-length: {}\r\n\r\n", body.len()).unwrap();
                sender.write_all(&body).unwrap();
                let mut said = [0; 12];
                let status = sender.read_exact(&mut said).map_or("none".to_string(), |()| String::from_utf8_lossy(&said[9..]).to_string());
                (status, from.elapsed())
            })
        };
        // The lock is let go of when the test says so, and by itself after a
        // time, so that nothing here waits for ever. Whether it was held
        // until the test said so is told then.
        let locked_for = LOCK_WAIT * 6;
        let lock = || {
            server.rt.block_on(async {
                let holder = session(&own).await;
                holder.batch_execute("BEGIN; LOCK TABLE iceberg_tables IN SHARE MODE").await.unwrap();
                let (let_go, told) = tokio::sync::oneshot::channel::<()>();
                let held = tokio::spawn(async move {
                    let held = tokio::time::timeout(locked_for, told).await.is_ok();
                    holder.batch_execute("ROLLBACK").await.unwrap();
                    held
                });
                (let_go, held)
            })
        };
        let looker = server.rt.block_on(session(&own));
        let waits = || {
            let question = "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND cardinality(pg_blocking_pids(pid)) > 0";
            until("a statement waits for the lock", || server.rt.block_on(looker.query_one(question, &[])).unwrap().get::<_, i64>(0) > 0);
        };

        let (let_go, held) = lock();
        let new = asks(1, 1);
        waits();
        let (open, new) = (asks(0, 2).join().unwrap(), new.join().unwrap());
        drop(let_go);
        let first = server.rt.block_on(held).unwrap();
        until("the rows it answered for are in the table", || server.held(0, &catalog) == 3);

        let (let_go, held) = lock();
        let newer = asks(2, 1);
        waits();
        let told = Instant::now();
        drop(conns);
        ingests.join().unwrap();
        drop(started.shard);
        started.tables.unwrap().shutdown().unwrap();
        started.engine.shutdown().unwrap();
        let ended = told.elapsed();
        let newer = newer.join().unwrap();
        drop(let_go);
        let second = server.rt.block_on(held).unwrap();

        let soon = |took: Duration| took < locked_for / 2;
        let right = [&open.0, &new.0, &newer.0] == ["200", "503", "503"] && soon(open.1) && soon(new.1) && soon(ended) && first && second;
        assert!(right, "an open table's request {open:?}, a new one's {new:?} and {newer:?}, the stop after {ended:?}; the lock held until then: {first}, {second}");
        server.rt.block_on(drop_database(url.trim(), &own));
        server.over();
    }

    /// Two servers are killed one after the other, each with a commit that
    /// waits in the database, and the third has read the log by then:
    /// whichever of the two is made, it is one alone, and the third stops by
    /// it. The fourth reads back what that commit does not hold.
    #[test]
    fn of_commits_that_outlive_two_servers_one_is_made_and_the_next_start_goes_by_it() {
        for first_is_first in [true, false] {
            let table = Restarts::new("twice");
            table.send_and_kill(table.start(), table.catalog.lose_an_answer(crate::catalog::Fate::Queued));
            // It may commit before it takes another request: its first
            // commit is of what it read back or of all it has.
            let answer = table.catalog.lose_an_answer(crate::catalog::Fate::Queued);
            let next = table.start();
            assert_eq!(next.read_back, 7);
            table.send_and_kill(next, answer);
            let third = table.start();
            assert_eq!(third.read_back, 14);
            if !first_is_first {
                table.catalog.turn_the_queue();
            }
            table.stops(third, 1, Whose::Killeds);
            let (rows, _) = table.held();
            assert!(rows == 7 || (rows, first_is_first) == (14, false), "{rows}");
            let last = table.start();
            assert_eq!(last.read_back + rows, 14);
            table.ends(last);
            assert_eq!((table.held().0, table.stopped().len()), (14, 1));
            table.over();
        }
    }

    /// Two servers with logs of their own on one table, each started again
    /// and killed between the other's commits: neither ever stops.
    #[test]
    fn servers_with_logs_of_their_own_do_not_stop_by_each_other() {
        let table = Restarts::new("two");
        let (mut one, mut other) = (table.start_on("one"), table.start_on("other"));
        let mut rows = 0;
        for round in 0..4 {
            table.send(&one, 2);
            table.send(&other, 3);
            rows += 5;
            table.holds(rows);
            match round {
                0 => {
                    table.ends_on(one, "one");
                    one = table.start_on("one");
                }
                1 => {
                    other.killed();
                    other = table.start_on("other");
                }
                _ => {}
            }
        }
        table.ends_on(one, "one");
        table.ends_on(other, "other");
        assert_eq!((table.held().0, table.stopped()), (20, Vec::new()));
        table.over();
    }

    /// A table that was set back under a server that runs, by hand or by a
    /// database that went on from a copy a little behind: nothing is committed
    /// on the older version, by the server at work, by its stop or by the next
    /// start, which is refused. What was taken meanwhile is in the log. Once
    /// the catalog names the later version again all of it is in the table,
    /// whether the server ran on or was started again. A start that is told to
    /// goes on from the older one, without what was committed since, and has
    /// forgotten the requests that brought it.
    #[test]
    fn a_server_whose_table_was_set_back_commits_nothing_until_it_is_told_from_where() {
        for (to, way) in [(0, "at work"), (1, "at work"), (0, "after its stop"), (1, "after its stop"), (0, "on from the older"), (1, "on from the older")] {
            let table = Restarts::new("back");
            let server = table.start();
            let at = || table.rt.block_on(table.catalog.current(&table.name)).unwrap();
            let mut places = vec![at().expect("the table is made")];
            for (rows, all) in [(7, 7), (5, 12), (3, 15)] {
                table.send(&server, rows);
                table.holds(all);
                places.push(at().unwrap());
            }
            // As after a failover, the catalog answers nobody for a while.
            table.catalog.go_away(true);
            assert!(table.rt.block_on(table.catalog.swap(&table.name, Some(&places[3]), &places[to])).unwrap());
            table.catalog.go_away(false);
            table.send(&server, 2);
            std::thread::sleep(Duration::from_millis(1200));
            let nothing_done = || assert_eq!((at().as_ref(), table.held().0, table.stopped().len()), (Some(&places[to]), [0, 7][to], 0), "{way}");
            nothing_done();
            // One that comes as the server is told to stop is among them.
            table.send(&server, 1);
            let forward = || assert!(table.rt.block_on(table.catalog.swap(&table.name, Some(&places[to]), &places[3])).unwrap());
            if way == "at work" {
                forward();
                table.holds(18);
                table.ends(server);
                let next = table.start();
                assert_eq!(next.read_back, 0);
                table.ends(next);
                table.over();
                continue;
            }
            drop((server.shard, server.tables));
            let said = format!("{:#}", server.engine.shutdown().unwrap_err());
            assert!(said.starts_with(&format!("3 rows are not in the table and stay in the write-ahead log, from which the next start reads them: the catalog at memory names version {} of the table {}, and this program has version 4, with 15 rows: ", to + 1, table.name)), "{said}");
            nothing_done();
            let said = table.refused();
            assert!(said.contains(&format!("names version {} of the table {}, and version 4 was made, with 15 rows: ", to + 1, table.name)) && said.contains(&format!("siglake catalog point {} {}", table.name, places[3])), "{said}");
            nothing_done();
            let kept = table.dir.join("wal/seen/0000000000000-9999999999.keys");
            std::fs::create_dir_all(kept.parent().unwrap()).unwrap();
            std::fs::write(&kept, [7; 16]).unwrap();
            let next = match way {
                "after its stop" => {
                    forward();
                    table.start()
                }
                _ => table.start_with("wal", &["--go-on-from-older-version"]),
            };
            assert_eq!((next.read_back, kept.exists()), (3, way == "after its stop"), "{way}");
            table.ends(next);
            assert_eq!((table.held().0, table.stopped().len()), (if way == "after its stop" { 18 } else { [3, 10][to] }, 0), "{way}");
            // And the start after that needs no telling.
            let next = table.start();
            assert_eq!(next.read_back, 0);
            table.ends(next);
            table.over();
        }
    }

    /// A start that is to go on from the older version, or to make the table
    /// anew, looks first at what else it was given: where it cannot read the
    /// tokens or the limits, or write its counters, it ends with the table,
    /// its lists and what is remembered of requests as they were, and with
    /// the counters of an earlier run. A start without such a setting is
    /// refused after it as before, and for the table and not for the file:
    /// it looks at that once its table is open.
    #[test]
    fn a_start_that_lacks_a_file_ends_before_it_leaves_out_a_version_or_makes_a_table_anew() {
        use clap::Parser;
        // The start of the program itself tells merges and folds of its log,
        // and with them the whole process.
        let _alone = crate::merge::BESIDE_TESTS.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let table = Restarts::new("lacks");
        let server = table.start();
        let at = || table.rt.block_on(table.catalog.current(&table.name)).unwrap();
        let mut places = Vec::new();
        for (rows, all) in [(7, 7), (5, 12)] {
            table.send(&server, rows);
            table.holds(all);
            places.push(at().unwrap());
        }
        table.ends(server);
        assert!(table.rt.block_on(table.catalog.swap(&table.name, Some(&places[1]), &places[0])).unwrap());
        let (wal, kept, counters) = (table.dir.join("wal"), table.dir.join("wal/seen/0000000000000-9999999999.keys"), table.dir.join("counters"));
        std::fs::create_dir_all(kept.parent().unwrap()).unwrap();
        std::fs::write(&kept, [7; 16]).unwrap();
        std::fs::write(&counters, "an earlier run's").unwrap();
        let started = |flags: &[&str]| {
            let asked = Asked::parse_from(["serve", "--listen", "127.0.0.1:0", "--ingest-threads", "1", "--workers", "2", "--sink", &table.url, "--wal-dir", wal.to_str().unwrap()].iter().chain(flags));
            let ended = run_serve(asked.serve);
            crate::merge::no_log_beside();
            format!("{:#}", ended.expect_err("it ends"))
        };
        let all = || (at(), crate::iceberg::tests::all_under(&table.dir.join("table")), kept.exists());
        let nowhere = table.dir.join("nowhere/file");
        let (nowhere, counters_at) = (nowhere.to_str().unwrap(), counters.to_str().unwrap());
        for (setting, refused) in [("--go-on-from-older-version", "and version 3 was made, with 12 rows: "), ("--make-over-old-files", "no table is made over them")] {
            if setting == "--make-over-old-files" {
                assert!(table.rt.block_on(table.catalog.forget(&table.name)).unwrap());
            }
            let before = all();
            for (flag, why) in [("--tokens", "read the tokens at"), ("--limits", "read the limits at"), ("--stats-log", "create")] {
                let said = started(&[setting, flag, nowhere]);
                assert!(said.starts_with(&format!("{why} {nowhere}")), "a start with {setting} that could not have its {flag} ended with something else: {said}");
                assert!(all() == before, "a start with {setting} that could not have its {flag} had changed something by then");
                let said = started(&[flag, nowhere]);
                assert!(said.contains(refused), "a start without {setting} looked at its {flag} before its table: {said}");
            }
            started(&[setting, "--stats-log", counters_at, "--tokens", nowhere]);
            assert_eq!(std::fs::read_to_string(&counters).unwrap(), "an earlier run's", "a start with {setting} that was refused had taken away the counters of an earlier run");
        }
        table.over();
    }

    /// A server makes the file of its counters once its tables are open, so
    /// that it may lie in a directory that only the making of the server's
    /// own table makes, and takes away then what an earlier run wrote there:
    /// not where its table is refused, and where it listens also with the
    /// setting by which it had looked at the file before.
    #[test]
    fn a_server_makes_and_empties_the_file_of_its_counters_once_its_tables_are_open() {
        use clap::Parser;
        const TOLD: &str = "SIGLAKE_TEST_COUNTERS";
        if let Ok(told) = std::env::var(TOLD) {
            // One that listens goes on until it is killed.
            eprintln!("it ends: {:#}", run_serve(Asked::parse_from(told.split('\n')).serve).unwrap_err());
            return;
        }
        let dir = scratch("counters");
        std::fs::create_dir_all(&dir).unwrap();
        let (url, wal, counters) = (format!("file://{}", dir.join("new/table").display()), dir.join("wal"), dir.join("new/counters"));
        let started = |flags: &[&str]| {
            let asked = ["serve", "--listen", "127.0.0.1:0", "--ingest-threads", "1", "--workers", "2", "--sink", &url, "--wal-dir", wal.to_str().unwrap(), "--stats-log", counters.to_str().unwrap()];
            let mut server = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "server::tests::a_server_makes_and_empties_the_file_of_its_counters_once_its_tables_are_open", "--nocapture"])
                .env(TOLD, [&asked[..], flags].concat().join("\n"))
                .env_remove("SIGLAKE_CATALOG")
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::piped())
                .spawn()
                .unwrap();
            let (mut said, mut listens) = (String::new(), false);
            for line in std::io::BufRead::lines(std::io::BufReader::new(server.stderr.take().unwrap())) {
                let line = line.unwrap();
                listens = line.starts_with("siglake listening on ");
                said += &format!("{line}\n");
                if listens {
                    break;
                }
            }
            let has = std::fs::read_to_string(&counters);
            server.kill().unwrap();
            server.wait().unwrap();
            (listens, has.is_ok_and(|has| has.contains("an earlier run's")), said)
        };
        let (listens, _, said) = started(&[]);
        assert!(listens, "the first start of a server whose counters lie where only the making of its table makes a directory: {said}");
        let earlier = "an earlier run's\n".repeat(1000);
        for setting in [&[][..], &["--go-on-from-older-version"]] {
            std::fs::write(&counters, &earlier).unwrap();
            let (listens, kept, said) = started(&[setting, &["--index", "none"]].concat());
            assert!(!listens && said.contains("it ends: the table at "), "{said}");
            assert!(kept, "a start with {setting:?} that its table refused had taken away the counters of an earlier run");
            let (listens, kept, said) = started(setting);
            assert!(listens, "{setting:?}: {said}");
            assert!(!kept, "a server started with {setting:?} writes its counters over those of an earlier run, and leaves the rest of them");
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// Nor does a server's upkeep go by the older version, by which the files
    /// of the later one are nobody's: also where no list says that a later one
    /// was made. Each look fails, and none is counted as good.
    #[test]
    fn a_servers_upkeep_deletes_nothing_while_its_table_is_set_back() {
        let table = Restarts::new("looks");
        let first = table.start();
        for (rows, all) in [(7, 7), (5, 12)] {
            table.send(&first, rows);
            table.holds(all);
        }
        table.ends(first);
        let wal = table.dir.join("wal");
        let (metrics, engine, tables, shard) = begun(&["--sink", &table.url, "--wal-dir", wal.to_str().unwrap(), "--upkeep-interval-secs", "0.05", "--upkeep-orphan-secs", "0.001", "--upkeep-keep-secs", "3600"]);
        until("a look is made", || metrics.upkeep_runs.load(Relaxed) > 0);
        let (at, metadata) = (table.rt.block_on(table.catalog.current(&table.name)).unwrap().unwrap(), table.dir.join("table/metadata"));
        let older = std::fs::read_dir(&metadata).unwrap().map(|entry| entry.unwrap().file_name().into_string().unwrap()).find(|name| name.starts_with("00002-")).unwrap();
        std::fs::remove_file(table.dir.join("table").join(crate::iceberg::CURRENT_LIST)).unwrap();
        assert!(table.rt.block_on(table.catalog.swap(&table.name, Some(&at), &format!("{}/metadata/{older}", table.url))).unwrap());
        // A look that was under way goes to its end.
        std::thread::sleep(Duration::from_millis(300));
        let under = || crate::iceberg::tests::all_under(&table.dir.join("table"));
        let looks = || (metrics.upkeep_runs.load(Relaxed), metrics.upkeep_failures.load(Relaxed));
        let (before, had) = (under(), looks());
        std::thread::sleep(Duration::from_millis(500));
        assert!(under() == before && before.keys().filter(|name| name.to_str().unwrap().contains("/data/")).count() >= 2);
        assert_eq!(looks().0, had.0);
        assert!(table.rt.block_on(table.catalog.swap(&table.name, Some(&format!("{}/metadata/{older}", table.url)), &at)).unwrap());
        until("a look is made again", || looks().0 > had.0 + 1);
        table.ends(Started { engine, tables, shard, read_back: 0 });
        assert_eq!(table.held().0, 12);
        table.over();
    }

    /// Two servers on two copies of one log: the second to commit finds the
    /// first's record and stops, and its next start goes on with what it has
    /// taken itself. So it goes each time the other has committed.
    #[test]
    fn of_two_servers_on_copies_of_one_log_the_second_to_commit_stops() {
        two_servers_on_copies_of_one_log(Restarts::new("copies"), None);
    }

    /// The same of two that begin their logs in one millisecond: what the
    /// first commits is not taken for the second's own.
    #[test]
    fn of_two_servers_on_copies_of_one_log_begun_in_one_millisecond_the_second_loses_no_row() {
        two_servers_on_copies_of_one_log(Restarts::new("copies_at_once"), Some(crate::metrics::unix_ms()));
    }

    fn two_servers_on_copies_of_one_log(table: Restarts, begun_at: Option<u64>) {
        let first = table.start();
        table.send(&first, 7);
        table.holds(7);
        table.ends(first);
        copy_dir(&table.dir.join("wal"), &table.dir.join("copy"));
        let chosen = || crate::wal::BEGUN_AT.lock().unwrap();
        chosen().extend(begun_at.map(|at| (table.dir.clone(), at)));
        let (one, other) = (table.start(), table.start_on("copy"));
        chosen().retain(|(under, _)| *under != table.dir);
        table.send(&one, 5);
        table.holds(12);
        table.send(&other, 3);
        table.stops(other, 1, Whose::Anothers);
        assert_eq!(table.held().0, 12);
        let other = table.start_on("copy");
        assert_eq!(other.read_back, 3);
        table.holds(15);
        table.ends_on(other, "copy");
        table.send(&one, 1);
        table.stops(one, 2, Whose::Anothers);
        let one = table.start();
        assert_eq!(one.read_back, 1);
        table.ends(one);
        assert_eq!((table.held().0, table.stopped().len()), (16, 2));
        table.over();
    }

    /// A server of several tables of a workspace, each kept in a catalog of
    /// its own, so that one that waits there keeps no other from its.
    struct Several {
        dir: PathBuf,
        root: String,
        names: Vec<crate::catalog::TableName>,
        rt: tokio::runtime::Runtime,
    }

    impl Several {
        fn new(workspace: &str, names: &[&str]) -> Several {
            let dir = scratch(workspace);
            let root = format!("file://{}", dir.join("root").display());
            let names = names.iter().map(|name| crate::catalog::TableName { namespace: workspace.to_string(), table: name.to_string() }).collect();
            Several { dir, root, names, rt: tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap() }
        }

        fn place(&self, table: usize) -> crate::sink::Store {
            let spec: SinkSpec = self.root.parse().unwrap();
            crate::sink::Store::open(&spec.child(&format!("{}/{}", self.names[table].namespace, self.names[table].table)), "us-west-2").unwrap().unwrap()
        }

        /// The servers that start from here on ask these for the tables.
        fn next_ask(&self, catalogs: &[Arc<crate::catalog::Catalog>]) {
            let urls: Vec<String> = (0..self.names.len()).map(|table| self.place(table).url).collect();
            let mut kept = crate::sink::KEPT_IN.lock().unwrap();
            kept.retain(|(of, ..)| !urls.contains(of));
            kept.extend(urls.into_iter().zip(catalogs).zip(&self.names).map(|((url, catalog), name)| (url, catalog.clone(), name.clone())));
        }

        fn start(&self) -> Started {
            let wal = self.dir.join("wal");
            let (metrics, engine, tables, shard) = begun(&["--sink", "null", "--tables-root", &self.root, "--new-tables", "--wal-dir", wal.to_str().unwrap()]);
            Started { engine, tables, shard, read_back: metrics.records_in.load(Relaxed) }
        }

        fn send(&self, to: &Started, table: usize, rows: usize) {
            assert_eq!(send(&self.rt, &to.shard, Signal::Logs, Some(&self.names[table].to_string()), None, logs(rows)), Ok(()));
            self.rt.block_on(to.shard.seal_now());
        }

        /// The rows of a table, as `catalog` has it.
        fn held(&self, table: usize, catalog: &Arc<crate::catalog::Catalog>) -> u64 {
            let store = self.place(table).in_catalog(catalog.clone(), self.names[table].clone());
            self.rt.block_on(crate::iceberg::read_snapshot_from_manifests(&store, crate::batch::Shape::Otel)).unwrap().map_or(0, |held| held.rows)
        }

        fn stopped(&self, table: usize) -> Vec<String> {
            let url = self.place(table).url;
            crate::commit::tests::STOPPED.lock().unwrap().iter().filter(|(of, _)| *of == url).map(|(_, said)| said.clone()).collect()
        }

        fn stopping(&self, table: usize) -> bool {
            crate::commit::tests::STOPPING.lock().unwrap().contains(&self.place(table).url)
        }

        fn ends(&self, server: Started) {
            self.rt.block_on(server.shard.seal_now());
            drop(server.shard);
            server.tables.unwrap().shutdown().unwrap();
            server.engine.shutdown().unwrap();
        }

        fn over(self) {
            self.next_ask(&[]);
            std::fs::remove_dir_all(&self.dir).unwrap();
        }
    }

    /// Until that holds, for a minute at the most.
    fn until(what: &str, holds: impl Fn() -> bool) {
        let from = Instant::now();
        while !holds() {
            assert!(from.elapsed() < Duration::from_secs(60), "in vain: {what}");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// In a real database, where `SIGLAKE_TEST_CATALOG` names one, and where
    /// a statement waits there without end: two tables of a server have
    /// commits that wait for their rows, it is killed, and the next server's
    /// wait behind them. The one row is let go of, the server finds the
    /// killed one's commit there and stops, but not before the other row is
    /// let go of as well and it has heard what became of its own commit
    /// there. So it is one stop, and the start after it finds both records
    /// and has nothing to stop for.
    #[test]
    fn a_server_that_stops_waits_for_its_other_tables_and_the_next_start_stops_no_more() {
        use crate::catalog::Catalog;
        use crate::iceberg::tests::{session, Way};
        let Some(url) = std::env::var("SIGLAKE_TEST_CATALOG").ok().filter(|url| !url.trim().is_empty()) else { return };
        let run = format!("chain_{}", uuid::Uuid::now_v7().simple());
        let server = Several::new(&run, &["one", "two"]);
        let way = server.rt.block_on(Way::to(url.trim()));
        let named = |url: &str| Catalog::postgres_waiting(&format!("{url}{}application_name={run}", if url.contains('?') { '&' } else { '?' }), Duration::ZERO);
        let looks = Catalog::postgres(url.trim());
        let held = || [server.held(0, &looks), server.held(1, &looks)];

        server.next_ask(&[named(&way.url), named(&way.url)]);
        let first = server.start();
        server.send(&first, 0, 1);
        server.send(&first, 1, 1);
        until("the tables are made", || held() == [1, 1]);
        let hold = |table: usize| {
            server.rt.block_on(async {
                let holder = session(url.trim()).await;
                holder.batch_execute("BEGIN").await.unwrap();
                let name = &server.names[table];
                assert_eq!(holder.query("SELECT 1 FROM iceberg_tables WHERE table_namespace = $1 AND table_name = $2 FOR UPDATE", &[&name.namespace, &name.table]).await.unwrap().len(), 1);
                holder
            })
        };
        let (holds_one, holds_two, looker) = (hold(0), hold(1), server.rt.block_on(session(url.trim())));
        let waiting = |so_many: i64| {
            let question = "SELECT count(*) FROM pg_stat_activity WHERE cardinality(pg_blocking_pids(pid)) > 0 AND application_name = $1";
            until("commits wait", || server.rt.block_on(looker.query_one(question, &[&run])).unwrap().get::<_, i64>(0) == so_many);
        };
        server.send(&first, 0, 7);
        server.send(&first, 1, 5);
        waiting(2);
        way.shut();
        first.killed();

        server.next_ask(&[named(url.trim()), named(url.trim())]);
        let next = server.start();
        assert_eq!(next.read_back, 12);
        waiting(4);
        server.rt.block_on(holds_one.batch_execute("ROLLBACK")).unwrap();
        until("it is to stop", || server.stopping(0));
        let from = Instant::now();
        while from.elapsed() < Duration::from_secs(1) {
            assert_eq!((server.stopped(0), server.stopped(1)), (Vec::new(), Vec::new()));
            std::thread::sleep(Duration::from_millis(20));
        }
        server.rt.block_on(holds_two.batch_execute("ROLLBACK")).unwrap();
        until("it has stopped", || !server.stopped(0).is_empty());
        assert!(from.elapsed() < crate::commit::STOP_WAITS, "{:?}", from.elapsed());
        assert_eq!(held(), [8, 6]);
        next.killed();

        server.next_ask(&[named(url.trim()), named(url.trim())]);
        let last = server.start();
        assert_eq!(last.read_back, 0);
        server.send(&last, 0, 2);
        server.send(&last, 1, 2);
        until("all rows are there", || held() == [10, 8]);
        server.ends(last);
        // One server stopped, at the one table and, where it still came to
        // that, at the other.
        assert!(server.stopped(0).len() == 1 && server.stopped(1).len() <= 1);
        server.over();
    }

    /// A server that stops at one table's commit while another's is on its
    /// way and does not come back: it waits as long as it may and no longer,
    /// and sends none for a third table meanwhile, whose rows it still takes
    /// into the log. What the other's commit comes to later is as without
    /// that wait: the next start stops at it, and the one after goes on with
    /// every row there once.
    #[test]
    fn a_server_that_stops_sends_nothing_more_and_waits_no_longer_than_it_says() {
        use crate::catalog::{Catalog, Fate};
        use crate::iceberg::tests::{delta, there};
        let server = Several::new("stops", &["one", "two", "three"]);
        let catalogs = [Catalog::memory(), Catalog::memory(), Catalog::memory()];
        let held = || [0, 1, 2].map(|table| server.held(table, &catalogs[table]));
        let sent = || [1, 2].map(|table: usize| catalogs[table].sent.load(std::sync::atomic::Ordering::SeqCst));
        server.next_ask(&catalogs);
        let first = server.start();
        for table in 0..3 {
            server.send(&first, table, 1);
        }
        until("the tables are made", || held() == [1, 1, 1]);
        let answer = catalogs[1].lose_an_answer(Fate::Late);
        server.send(&first, 1, 5);
        server.rt.block_on(async { tokio::time::timeout(Duration::from_secs(60), answer.done()).await.expect("the commit is sent") });
        // Another's record of the first table's log.
        let log = crate::wal::log_name(&server.dir.join("wal/tables").join(server.names[0].to_string())).unwrap();
        server.rt.block_on(async {
            let place = server.place(0);
            let mut other = crate::iceberg::Table::open(place.clone(), Default::default()).await.unwrap().unwrap();
            let file = there(&place, "others", 1).await;
            other.append_logged(&[file], Some(&delta(1, "api")), Some((&log, &format!("{}|0/1:1", unix_ms())))).await.unwrap();
        });
        server.send(&first, 0, 2);
        until("it is to stop", || server.stopping(0));
        let (from, before) = (Instant::now(), sent());
        server.send(&first, 2, 3);
        until("it has stopped", || !server.stopped(0).is_empty());
        let took = from.elapsed();
        assert!(took > crate::commit::STOP_WAITS - Duration::from_millis(200) && took < crate::commit::STOP_WAITS + Duration::from_secs(1), "{took:?}");
        assert_eq!((sent(), held()), (before, [11, 1, 1]));
        first.killed();
        std::mem::forget(answer);

        let next = server.start();
        assert_eq!(next.read_back, 2 + 5 + 3);
        until("the next start stops at the other's", || !server.stopped(1).is_empty());
        assert!(server.stopped(1)[0].contains(Whose::Killeds.words()));
        next.killed();
        let last = server.start();
        until("all rows are there", || held() == [13, 6, 4]);
        server.ends(last);
        assert_eq!((held(), [0, 1, 2].map(|table| server.stopped(table).len())), ([13, 6, 4], [1, 1, 0]));
        server.over();
    }

    /// Without a log it ends at once: no start after it reads its rows back,
    /// or stops at the other's commit where that is made late, and what it
    /// took for as long as it waited would be lost.
    #[test]
    fn a_server_without_a_log_that_stops_waits_for_none_of_its_tables() {
        use crate::catalog::{Catalog, Fate};
        let server = Several::new("stops_bare", &["one", "two"]);
        let catalogs = [Catalog::memory(), Catalog::memory()];
        server.next_ask(&catalogs);
        let (_, engine, tables, shard) = begun(&["--sink", "null", "--no-wal", "--tables-root", &server.root, "--new-tables"]);
        let first = Started { engine, tables, shard, read_back: 0 };
        for table in 0..2 {
            server.send(&first, table, 1);
        }
        until("the tables are made", || [0, 1].map(|table| server.held(table, &catalogs[table])) == [1, 1]);
        let answer = catalogs[1].lose_an_answer(Fate::Late);
        server.send(&first, 1, 5);
        server.rt.block_on(async { tokio::time::timeout(Duration::from_secs(60), answer.done()).await.expect("the commit is sent") });
        // The first table leaves its catalog, and no commit of it can be made.
        assert!(server.rt.block_on(catalogs[0].forget(&server.names[0])).unwrap());
        server.send(&first, 0, 2);
        until("it is to stop", || server.stopping(0));
        let from = Instant::now();
        until("it has stopped", || !server.stopped(0).is_empty());
        assert!(from.elapsed() < Duration::from_secs(1), "{:?}", from.elapsed());
        first.killed();
        std::mem::forget(answer);
        server.over();
    }

    fn copy_dir(from: &std::path::Path, to: &std::path::Path) {
        std::fs::create_dir_all(to).unwrap();
        for entry in std::fs::read_dir(from).unwrap() {
            let entry = entry.unwrap();
            match entry.file_type().unwrap().is_dir() {
                true => copy_dir(&entry.path(), &to.join(entry.file_name())),
                false => drop(std::fs::copy(entry.path(), to.join(entry.file_name())).unwrap()),
            }
        }
    }

    #[test]
    fn what_is_mended_in_a_request_is_told_its_sender_with_its_next() {
        let dir = scratch("told");
        let root = format!("file://{}", dir.join("root").display());
        let (metrics, engine, tables, shard) = begun(&["--sink", "null", "--no-wal", "--tables-root", &root, "--new-tables"]);
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        // A string of three bytes that are no text, as a body, in a record, a scope's and a resource's.
        let mut malformed = Vec::new();
        for field in [1, 5, 2, 2, 1] {
            let inner = if malformed.is_empty() { vec![0xff, 0xfe, b'a'] } else { std::mem::take(&mut malformed) };
            crate::pb::put_bytes(&mut malformed, field, &inner);
        }
        let malformed = Bytes::from(malformed);
        let named = |table: &'static str| {
            let mut headers = HeaderMap::new();
            headers.insert(TABLE_HEADER, HeaderValue::from_static(table));
            Named::of(&headers)
        };
        // As a request is taken and answered: what its answer says.
        let send = |sender: &Sender, table: &'static str, body: Bytes| {
            let named = named(table);
            let untold = sender.untold(&named, Signal::Logs);
            let taken = rt.block_on(take_sent(&shard, named.addressed(Signal::Logs).telling(&untold), body.clone(), Encoding::Identity, body));
            assert!(taken.is_ok());
            told(&shard, &untold)
        };
        // Two connections that send to one table. The door takes the
        // records, since their framing is right, and their own answers say
        // nothing: they are not decoded yet.
        let (one, other) = (Sender::default(), Sender::default());
        assert_eq!(send(&one, "acme.logs", malformed.clone()), None);
        assert_eq!(send(&one, "acme.logs", malformed.clone()), None);
        rt.block_on(shard.seal_now());
        let from = Instant::now();
        while metrics.repaired_text.load(Relaxed) < 2 && from.elapsed() < Duration::from_secs(20) {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(metrics.repaired_text.load(Relaxed), 2);
        // The connection that did not send them is told nothing, and the
        // one that did nothing with a request for another table.
        assert_eq!(send(&other, "acme.logs", logs(1)), None);
        assert_eq!(send(&one, "acme.more", logs(1)), None);
        // With its next request for the table it is told, once.
        assert_eq!(send(&one, "acme.logs", logs(1)), Some(crate::repairs::said(2, [2, 0, 0])));
        assert_eq!(send(&one, "acme.logs", logs(1)), None);
        assert_eq!((metrics.partial_success.load(Relaxed), metrics.requests.load(Relaxed), metrics.records_in.load(Relaxed)), (1, 6, 6));
        // What the answer is then: a partial success that rejects nothing, with the message.
        assert_eq!(partial_success("ab").as_ref(), [0x0a, 4, 0x12, 2, b'a', b'b']);
        assert_eq!(partial_success_json("ab").as_ref(), br#"{"partialSuccess":{"errorMessage":"ab"}}"#);
        // A connection is kept told of the tables it named last, and of no more than so many.
        let first = one.untold(&named("acme.logs"), Signal::Logs);
        assert!(Arc::ptr_eq(&first, &one.untold(&named("acme.logs"), Signal::Logs)));
        assert!(!Arc::ptr_eq(&first, &one.untold(&named("acme.logs"), Signal::Traces)));
        for table in ["a.t1", "a.t2", "a.t3", "a.t4", "a.t5", "a.t6", "a.t7", "a.t8"] {
            one.untold(&named(table), Signal::Logs);
        }
        assert_eq!(one.untold.lock().unwrap().len(), Sender::TABLES);
        assert!(!Arc::ptr_eq(&first, &one.untold(&named("acme.logs"), Signal::Logs)));
        drop(shard);
        tables.unwrap().shutdown().unwrap();
        engine.shutdown().unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// Whether `closed` comes true within a second.
    async fn soon(closed: impl Fn() -> bool) -> bool {
        for _ in 0..100 {
            if closed() {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        false
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_connection_ends_at_its_age_with_what_is_under_way_answered() {
        let (age, think) = (Some(Duration::from_millis(100)), Duration::from_millis(300));

        // HTTP/1: the request under way when the age comes is answered, and
        // the answer says that the connection ends with it.
        let (addr, _leave, served) = one_connection(age, think).await;
        let mut sender = http1(addr).await;
        let resp = sender.send_request(get(addr)).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(resp.headers().get("connection").map(|value| value.as_bytes()), Some(&b"close"[..]));
        assert_eq!(&resp.into_body().collect().await.unwrap().to_bytes()[..], b"ok");
        assert!(served.await.unwrap());
        assert!(soon(|| sender.is_closed()).await);

        // HTTP/2: the same, said with GOAWAY.
        let (addr, _leave, served) = one_connection(age, think).await;
        let mut sender = http2(addr).await;
        let resp = sender.send_request(get(addr)).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(&resp.into_body().collect().await.unwrap().to_bytes()[..], b"ok");
        assert!(served.await.unwrap());
        assert!(soon(|| sender.is_closed()).await);

        // One with nothing under way ends at its age too.
        let (addr, _leave, served) = one_connection(age, Duration::ZERO).await;
        let sender = http1(addr).await;
        assert!(served.await.unwrap());
        assert!(soon(|| sender.is_closed()).await);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_connection_is_kept_until_its_age_or_until_the_server_leaves() {
        // Short of its age it answers one request after another and says
        // nothing of ending.
        let (addr, leave, served) = one_connection(Some(Duration::from_secs(3600)), Duration::ZERO).await;
        let mut sender = http1(addr).await;
        for _ in 0..3 {
            let resp = sender.send_request(get(addr)).await.unwrap();
            assert_eq!((resp.status(), resp.headers().get("connection")), (StatusCode::OK, None));
            resp.into_body().collect().await.unwrap();
        }
        assert!(!sender.is_closed() && !served.is_finished());
        // The server told to stop, it ends, and not by its age.
        leave.send(true).unwrap();
        assert!(!served.await.unwrap());
        assert!(soon(|| sender.is_closed()).await);

        // With no age given it is the sender's to end.
        let (addr, _leave, served) = one_connection(None, Duration::ZERO).await;
        let mut sender = http2(addr).await;
        let resp = sender.send_request(get(addr)).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        resp.into_body().collect().await.unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!sender.is_closed() && !served.is_finished());
        drop(sender);
        assert!(!served.await.unwrap());
    }

    #[test]
    fn a_request_sent_as_json_is_known_by_its_content_type_and_refused_in_json() {
        for (content_type, json) in [
            ("application/json", true),
            ("application/json; charset=utf-8", true),
            ("Application/JSON ;charset=UTF-8", true),
            ("application/x-protobuf", false),
            ("application/jsonl", false),
            ("text/plain", false),
            ("", false),
        ] {
            assert_eq!(is_json(content_type), json, "{content_type}");
        }
        assert_eq!(status_json(StatusCode::NOT_FOUND, "no table \"t\""), r#"{"code":5,"message":"no table \"t\""}"#);
        let full = refused_json(StatusCode::TOO_MANY_REQUESTS, "no room");
        assert_eq!((full.status(), full.headers()[CONTENT_TYPE].to_str().unwrap(), full.headers()["retry-after"].to_str().unwrap()), (StatusCode::TOO_MANY_REQUESTS, "application/json", "1"));
        let unknown = refused_json(StatusCode::UNAUTHORIZED, "no token");
        assert_eq!(unknown.headers()[WWW_AUTHENTICATE].to_str().unwrap(), "Bearer");
        assert!(unknown.headers().get("retry-after").is_none());
    }

    #[test]
    fn a_connections_age_is_taken_a_tenth_either_side() {
        let age = Duration::from_secs(300);
        let ages: Vec<Duration> = (0..200).map(|_| about(age)).collect();
        assert!(ages.iter().all(|a| *a >= age.mul_f64(0.9) && *a <= age.mul_f64(1.1)), "{ages:?}");
        assert!(ages.iter().any(|a| *a != ages[0]));
    }
}
