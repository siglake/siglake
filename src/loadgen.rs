//! `siglake loadgen`: send OTLP log requests as fast as the server takes them.
//!
//! Requests come from a payload file (replayed from memory) or from the source
//! Parquet file (converted on the fly by a pool of converter threads, the way
//! the Hippodrome loaders work through the file row group by row group).
//! Each connection sends one request at a time and waits for its
//! acknowledgement.

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{anyhow, bail, Context, Result};
use bytes::{BufMut, Bytes, BytesMut};
use clap::Args;
use http_body_util::{BodyExt, Empty, Full};
use hyper::header::{CONTENT_ENCODING, CONTENT_TYPE, HOST, RETRY_AFTER};
use hyper::{Request, StatusCode};
use hyper_util::rt::{TokioExecutor, TokioIo};
use serde::{Deserialize, Serialize};
use tokio::net::TcpStream;

use crate::bench::{append_result, compress};
use crate::convert::{Converter, SourceFile};
use crate::metrics::{cpu_seconds, Snapshot};
use crate::payload_file::{Encoding, Form, Frame, PayloadFile};

#[derive(Args, Debug)]
pub struct LoadgenArgs {
    /// Server address, host:port.
    #[arg(long, default_value = "127.0.0.1:4318")]
    pub target: String,
    /// The table the server writes, which says what the payloads are and
    /// where they are sent: `otel` or `events` for logs, `traces` for spans.
    #[arg(long, default_value = "otel")]
    pub shape: crate::batch::Shape,
    /// Replay this payload file (written by `siglake prep`).
    #[arg(long, conflicts_with = "parquet")]
    pub payloads: Option<PathBuf>,
    /// Convert this source Parquet file to OTLP on the fly.
    #[arg(long)]
    pub parquet: Option<PathBuf>,
    /// Connections, each sending one request at a time.
    #[arg(long, default_value_t = 16)]
    pub connections: usize,
    /// Tables the requests name, by the header `siglake-table`: each
    /// connection sends to one of them, the connections dealt among them in
    /// turn. Without it a request names none and goes to the server's own
    /// table.
    #[arg(long, value_delimiter = ',')]
    pub tables: Vec<String>,
    /// Workspaces the requests name, by the header `siglake-workspace`, dealt
    /// among the connections as --tables are: the server puts the rows in
    /// the workspace's table of the payload's kind of telemetry.
    #[arg(long, value_delimiter = ',', conflicts_with = "tables")]
    pub workspaces: Vec<String>,
    /// The token every request bears (`Authorization: Bearer <token>`), for
    /// a server that was given tokens.
    #[arg(long)]
    pub token: Option<String>,
    /// Move the times of every request to now before it is sent: its
    /// latest time becomes the moment of sending
    /// and the others keep their distance from it. For a load of hours,
    /// whose rows would otherwise carry the payload file's span of time
    /// over and over. It costs the sender a decompression and a
    /// compression of each request. With --payloads, stored plain or as
    /// zstd.
    #[arg(long)]
    pub times_now: bool,
    /// With --times-now: leave no time of a request more than this many
    /// seconds before its latest. A request whose rows are farther apart
    /// in the payload file has them brought nearer in proportion, in the
    /// order they had; without this they keep their distance, which for a
    /// file made from a table's rows may be a day and more, where what a
    /// sender sends is moments old.
    #[arg(long)]
    pub times_within_secs: Option<f64>,
    /// Send each request of a payload file uncompressed, whatever the file
    /// stores it as: what a sender that does not compress sends. It costs
    /// the sender a decompression of each request. With --payloads, stored
    /// plain or as zstd.
    #[arg(long)]
    pub plain: bool,
    /// Use OTLP/gRPC over HTTP/2 instead of OTLP/HTTP over HTTP/1.1.
    #[arg(long)]
    pub grpc: bool,
    /// Stop after this many seconds. A payload file is replayed in a loop
    /// until then.
    #[arg(long)]
    pub seconds: Option<f64>,
    /// Send only one part of a payload file's requests, as `2/3` for the
    /// second of three: every third request, starting at the second. For
    /// several load generators that send one file between them, each to a
    /// server of its own.
    #[arg(long)]
    pub part: Option<String>,
    /// Stop after sending at least this many rows.
    #[arg(long)]
    pub max_rows: Option<u64>,
    /// Send no more than this many rows a second, all connections together:
    /// a request waits for its turn before it is sent. For a table that
    /// gets a trickle, where the default sends as fast as it is answered.
    #[arg(long)]
    pub rows_per_second: Option<f64>,
    /// Log records per request (Parquet source).
    #[arg(long, default_value_t = 2000)]
    pub batch_rows: usize,
    /// Converter threads (Parquet source).
    #[arg(long, default_value_t = 8)]
    pub converters: usize,
    /// First source row group (Parquet source).
    #[arg(long, default_value_t = 0)]
    pub first_row_group: usize,
    /// Request body compression (Parquet source): none, gzip or zstd.
    #[arg(long, default_value = "none")]
    pub encoding: Encoding,
    /// After sending, wait until the server reports every acknowledged row
    /// committed, and report that time too. Waited for no longer than
    /// --wait-committed-secs: past that the sender says so, writes its
    /// record with `committed` false and ends as a command that failed.
    #[arg(long)]
    pub wait_committed: bool,
    /// Then wait until the server's merges have left the table at rest,
    /// and report that time too: by the server's `/stats` no merge is under
    /// way and none waits, no rows have been committed for longer than the
    /// server waits before it puts together what a table gone quiet has
    /// waiting (its --merge-quiet-secs, which it says in `/stats`), and no
    /// merge has ended for a few of its commit intervals. So the merges a
    /// server begins some time after its last commit are waited for, and a
    /// server stopped when the sender returns leaves a merged table. The
    /// commit is waited for first, with --wait-committed or without.
    /// Waited for no longer than --wait-merged-secs: past that the sender
    /// says so, writes its record with `settled` false and ends as a
    /// command that failed. For a server that merges (--merge, its
    /// default): what a compactor beside it has to do is not looked at.
    #[arg(long)]
    pub wait_merged: bool,
    /// Seconds --wait-committed waits at the most.
    #[arg(long, default_value_t = 600.0)]
    pub wait_committed_secs: f64,
    /// Seconds --wait-merged waits at the most, from the commit: the
    /// merges of a table of billions of rows take a good part of an hour.
    #[arg(long, default_value_t = 3600.0)]
    pub wait_merged_secs: f64,
    /// Send a request that failed on the way again, on a new connection,
    /// until it is accepted: what a collector does with a request that was
    /// not acknowledged. For a server that is stopped and started under
    /// the load. A request that was sent and is owed its answer when the
    /// load's time is up is sent again all the same until the answer
    /// comes, for a minute more at the most: no new request is started
    /// then, and what was given up is counted (`unanswered`).
    #[arg(long)]
    pub retry_failed: bool,
    /// Seconds a request the server will not take for now (429, 503; over
    /// gRPC UNAVAILABLE, or RESOURCE_EXHAUSTED with a RetryInfo) is sent
    /// again for at the most, counted from when it was first sent. While
    /// a load's time runs (--seconds) no request is given up: this holds
    /// once that time is up, and throughout a load without one. A request
    /// given up is counted (`given_up`, and among `unanswered`), no other
    /// is started, and the command fails; a server that takes the request
    /// within this time loses nothing. Each kind of such answer is said
    /// once and counted (`send_again`). The request is sent again after
    /// 20 ms, a little later each time and after a second at the most,
    /// whatever wait the server asks for (`Retry-After`, the delay of a
    /// RetryInfo): that wait is said and recorded, and not kept to. 0:
    /// without end.
    #[arg(long, default_value_t = 120.0)]
    pub send_again_secs: f64,
    /// Give no request a name. Without this every request bears an
    /// `Idempotency-Key` of its own, the same each time that request is
    /// sent again: a payload file is sent over and over, and a server that
    /// remembers requests takes the same bytes for one table once unless
    /// their sender names them apart. With this that is what it does with
    /// a file's second round.
    #[arg(long)]
    pub unnamed_requests: bool,
    /// Seconds a request may wait for its answer before it counts as failed
    /// and its connection is given up; 0 waits for ever. A server that is
    /// gone, machine and all, closes nothing and answers nothing: only the
    /// sender's own clock says so.
    #[arg(long, default_value_t = 30.0)]
    pub request_timeout_secs: f64,
    /// Runtime threads driving the connections.
    #[arg(long, default_value_t = 4)]
    pub client_threads: usize,
    /// Free-form name recorded with the result.
    #[arg(long, default_value = "")]
    pub label: String,
    /// The server's arguments, recorded with the result.
    #[arg(long, default_value = "", allow_hyphen_values = true)]
    pub server_config: String,
    /// Append the result as a JSON line to this file.
    #[arg(long)]
    pub out: Option<PathBuf>,
}

#[derive(Default)]
struct Counters {
    rows: AtomicU64,
    requests: AtomicU64,
    raw_bytes: AtomicU64,
    wire_bytes: AtomicU64,
    errors: AtomicU64,
    retries: AtomicU64,
    reconnects: AtomicU64,
    resent: AtomicU64,
    timed_out: AtomicU64,
    unanswered: AtomicU64,
    /// Requests given up after the server would not take them for longer
    /// than a request is sent again, which are among the unanswered too.
    given_up: AtomicU64,
    /// Requests the server refused, which are among the errors too; those
    /// refused one after another, over all the connections, since a request
    /// was last taken; and connections that ended on an error.
    refused: AtomicU64,
    refused_run: AtomicU64,
    lost: AtomicU64,
}

/// What a server has refused requests with: each status and the server's
/// words with it once, and how many requests were answered so.
#[derive(Default)]
struct Refusals(Mutex<Vec<Refusal>>);

#[derive(Debug, Clone, Serialize)]
struct Refusal {
    said: String,
    requests: u64,
}

/// The kinds of refusal that are told apart: a server whose words differ
/// from one request to the next has the rest counted together.
const REFUSAL_KINDS: usize = 16;
const OTHER_REFUSALS: &str = "refusals of other kinds";

impl Refusals {
    /// Count a refusal, and say whether it is the first of its kind: that
    /// one is said, and no other.
    fn count(&self, why: &str) -> bool {
        let mut kinds = self.0.lock().expect("the refusals");
        let why = match kinds.len() >= REFUSAL_KINDS && !kinds.iter().any(|kind| kind.said == why) {
            true => OTHER_REFUSALS,
            false => why,
        };
        match kinds.iter_mut().find(|kind| kind.said == why) {
            Some(kind) => {
                kind.requests += 1;
                false
            }
            None => {
                kinds.push(Refusal { said: why.to_string(), requests: 1 });
                true
            }
        }
    }

    fn kinds(&self) -> Vec<Refusal> {
        self.0.lock().expect("the refusals").clone()
    }
}

/// What a server has answered requests it would not take for now, which
/// are sent again: each status and the server's words with it once, how
/// many answers said so, and the longest wait one of them asked for.
#[derive(Default)]
struct SendAgains(Mutex<Vec<SendAgain>>);

#[derive(Debug, Clone, Serialize)]
struct SendAgain {
    said: String,
    answers: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    wait_asked_s: Option<f64>,
}

const OTHER_SEND_AGAINS: &str = "answers of other kinds";

impl SendAgains {
    /// Count such an answer, and say whether it is the first of its kind:
    /// that one is said, and no other.
    fn count(&self, why: &str, asked: Option<Duration>) -> bool {
        let mut kinds = self.0.lock().expect("the answers");
        let why = match kinds.len() >= REFUSAL_KINDS && !kinds.iter().any(|kind| kind.said == why) {
            true => OTHER_SEND_AGAINS,
            false => why,
        };
        let asked = asked.map(|asked| asked.as_secs_f64());
        match kinds.iter_mut().find(|kind| kind.said == why) {
            Some(kind) => {
                kind.answers += 1;
                kind.wait_asked_s = match (kind.wait_asked_s, asked) {
                    (Some(most), Some(asked)) => Some(most.max(asked)),
                    (most, asked) => most.or(asked),
                };
                false
            }
            None => {
                kinds.push(SendAgain { said: why.to_string(), answers: 1, wait_asked_s: asked });
                true
            }
        }
    }

    fn kinds(&self) -> Vec<SendAgain> {
        self.0.lock().expect("the answers").clone()
    }
}

/// How many requests refused one after another, none taken between, end a
/// sender: as many as one round of its payload file holds, and of a file of
/// more requests than this, or of rows converted as they are sent, this
/// many. A server that refuses all of them takes none however long it is
/// sent them.
const REFUSED_RUN: usize = 1000;

#[derive(Debug, Serialize)]
struct LoadResult {
    label: String,
    /// The release and the commit of the program that sent: the server's
    /// too where both are the one program, as in the benchmark scripts.
    version: &'static str,
    server_config: String,
    mode: &'static str,
    protocol: &'static str,
    /// What the requests were written as: protobuf, or OTLP's JSON.
    form: &'static str,
    encoding: String,
    connections: usize,
    /// The rows a second the sender was held to, where it was.
    #[serde(skip_serializing_if = "Option::is_none")]
    paced_rows_per_s: Option<f64>,
    rows: u64,
    requests: u64,
    otlp_bytes: u64,
    wire_bytes: u64,
    errors: u64,
    /// Times a request was sent again: once for each answer that the
    /// server would not take it for now (`send_again`), and with
    /// --retry-failed once for each request that failed on the way.
    retries: u64,
    /// What the server answered the requests it would not take for now:
    /// each status and the server's words once, with the answers that said
    /// so and the longest wait one of them asked for, in seconds.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    send_again: Vec<SendAgain>,
    /// Connections opened again because the server had ended the one
    /// before, as it does when a connection reaches its age.
    reconnects: u64,
    /// Requests sent a second time because the first went out on a
    /// connection the server was ending and was not acknowledged.
    resent: u64,
    /// Requests given up because no answer came in the time allowed.
    timed_out: u64,
    /// Requests that were sent, were not answered and were not sent again
    /// until they were: the server may hold their rows, and nothing here
    /// counts them as acknowledged. With --retry-failed there is one only
    /// where the server stayed away longer past the load's time than the
    /// sender goes on asking. Among them are the requests given up after
    /// the server would not take them for longer than --send-again-secs
    /// (`given_up`).
    unanswered: u64,
    given_up: u64,
    /// Requests the server refused, which are not sent again; they are
    /// among `errors` too. And what it refused them with: each status and
    /// the server's words once, with the requests answered so.
    refused: u64,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    refusals: Vec<Refusal>,
    /// The sender stopped because the server refused request after request
    /// and took none between ([`REFUSED_RUN`]).
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    all_refused: bool,
    /// Connections that ended on an error.
    lost_connections: u64,
    /// First request sent to last acknowledgement received.
    send_seconds: f64,
    rows_per_s: f64,
    otlp_mb_per_s: f64,
    /// First request sent to every acknowledged row committed.
    committed_seconds: Option<f64>,
    committed_rows_per_s: Option<f64>,
    /// Where the commit was waited for: whether every acknowledged row was
    /// committed in the time allowed.
    committed: Option<bool>,
    /// First request sent to the server's being seen, after the commit,
    /// with no merge of the rows just written under way: the merges that
    /// were due while the load ran. Not the merges of a table gone quiet,
    /// which begin later: see `settled_seconds`.
    merged_seconds: Option<f64>,
    merged_rows_per_s: Option<f64>,
    /// With --wait-merged, where any row was taken: whether the server's
    /// merges left the table at rest in the time allowed. A table that was
    /// not settled is one whose files may still change.
    settled: Option<bool>,
    /// First request sent to the table at rest: the last merge of any kind
    /// in the table, or the commit where none ran after it. Where the
    /// server merged what the quiet table had waiting, its wait before it
    /// does that is in this time.
    settled_seconds: Option<f64>,
    settled_rows_per_s: Option<f64>,
    /// How long the sender waited after the commit to know that, the time
    /// the rest had to last included; and the merges the server put in the
    /// table meanwhile, of rows just written, of old files and folds.
    settle_wait_seconds: Option<f64>,
    merges_while_waiting: Option<u64>,
    latency_ms_p50: f64,
    latency_ms_p90: f64,
    latency_ms_p99: f64,
    latency_ms_max: f64,
    client_cpu_s: f64,
    server_cpu_s: Option<f64>,
    server_cpu_cores_avg: Option<f64>,
    /// Server CPU cores busy while requests were being sent.
    server_cpu_cores_sending: Option<f64>,
    server_parquet_bytes: Option<u64>,
    server_files: Option<u64>,
    server_commits: Option<u64>,
    /// Commit attempts that lost a race with another node and were retried.
    server_commit_conflicts: Option<u64>,
    /// The longest the server waited between two commits, which is its
    /// commit interval unless other servers write to the table.
    server_commit_pace_max_ms: Option<u64>,
    /// Time the committer spent inside commits, all attempts included.
    server_commit_seconds: Option<f64>,
    /// Of that: merging, encoding and storing the table's aggregates.
    server_aggregate_seconds: Option<f64>,
    /// Bytes of the aggregates objects the commits named.
    server_aggregate_bytes: Option<u64>,
    /// Index files recorded in the table with their data files.
    server_index_files: Option<u64>,
    /// Of the commit time: gathering each commit's index files into one
    /// object and storing it.
    server_statistics_seconds: Option<f64>,
    /// Bytes of those objects.
    server_statistics_bytes: Option<u64>,
    /// Bytes of the table metadata files the commits wrote.
    server_metadata_bytes: Option<u64>,
    /// After commits: writing the list of the table's files for readers.
    server_file_list_seconds: Option<f64>,
    /// Bytes of those lists, each of which names every file.
    server_file_list_bytes: Option<u64>,
    server_rss_gb: Option<f64>,
    /// Server CPU from the first request to `merged_seconds`, and to
    /// `settled_seconds`.
    server_cpu_s_merged: Option<f64>,
    server_cpu_s_settled: Option<f64>,
    /// Merges behind ingest: how many, the snapshots that put them in the
    /// table, the files made and the files they were made of, how many of
    /// those were still in memory, rows and bytes, and failures.
    server_merges: Option<u64>,
    server_merge_commits: Option<u64>,
    server_merged_files: Option<u64>,
    server_merge_source_files: Option<u64>,
    server_merge_from_memory: Option<u64>,
    server_rows_merged: Option<u64>,
    server_merge_bytes: Option<u64>,
    server_merge_failures: Option<u64>,
    /// Merges of old files into larger ones, and their rows.
    server_old_merges: Option<u64>,
    server_old_rows_merged: Option<u64>,
    /// Their time, summed over merges that overlap.
    server_merge_fetch_seconds: Option<f64>,
    server_merge_splice_seconds: Option<f64>,
    /// Rows of small row groups the server's merges wrote again as larger ones.
    server_merge_again_rows: Option<u64>,
    server_merge_index_seconds: Option<f64>,
    server_merge_store_seconds: Option<f64>,
    server_merge_commit_seconds: Option<f64>,
    /// Upkeep in the server during the run: commits that only took old
    /// snapshots out of the metadata, looks over the store, versions
    /// retired, objects and bytes deleted, of those objects the ones no
    /// version named, looks and deletes that failed, and the looks' time.
    server_expire_commits: Option<u64>,
    server_upkeep_runs: Option<u64>,
    server_upkeep_versions: Option<u64>,
    server_upkeep_objects: Option<u64>,
    server_upkeep_bytes: Option<u64>,
    server_upkeep_orphans: Option<u64>,
    server_upkeep_failures: Option<u64>,
    server_upkeep_failed_deletes: Option<u64>,
    server_upkeep_seconds: Option<f64>,
    /// Rows past the table's retention that the server took out of it
    /// during the run, and the files they were in.
    server_retention_files: Option<u64>,
    server_retention_rows: Option<u64>,
}

enum Conn {
    Http1(hyper::client::conn::http1::SendRequest<Full<Bytes>>),
    Http2(hyper::client::conn::http2::SendRequest<Full<Bytes>>),
}

/// A connection, or an error when the server has not taken it in ten
/// seconds.
async fn connect(target: &str, grpc: bool) -> Result<Conn> {
    match tokio::time::timeout(Duration::from_secs(10), connect_once(target, grpc)).await {
        Ok(conn) => conn,
        Err(_) => bail!("connect {target}: no answer in ten seconds"),
    }
}

async fn connect_once(target: &str, grpc: bool) -> Result<Conn> {
    let stream = TcpStream::connect(target).await.with_context(|| format!("connect {target}"))?;
    stream.set_nodelay(true)?;
    let io = TokioIo::new(stream);
    if grpc {
        let (sender, conn) = hyper::client::conn::http2::Builder::new(TokioExecutor::new())
            .initial_stream_window_size(8 << 20)
            .initial_connection_window_size(32 << 20)
            .max_frame_size(1 << 20)
            .handshake(io)
            .await?;
        tokio::spawn(conn);
        Ok(Conn::Http2(sender))
    } else {
        let (sender, conn) = hyper::client::conn::http1::handshake(io).await?;
        tokio::spawn(conn);
        Ok(Conn::Http1(sender))
    }
}

impl Conn {
    /// Whether the server has ended it: the next request wants another.
    fn is_closed(&self) -> bool {
        match self {
            Conn::Http1(sender) => sender.is_closed(),
            Conn::Http2(sender) => sender.is_closed(),
        }
    }
}

/// How long past the load's time a sender that sends again what failed
/// (`--retry-failed`) goes on asking for the answer to a request it has
/// sent: a server that is started again answers in seconds, and one that
/// stays away is not waited for without end.
const OWED_FOR: Duration = Duration::from_secs(60);

/// Whether a sender gives up the request it has in hand: never while the
/// load's time is not up. Once it is, a request is given up unless
/// `asked_again`: it was sent, no answer came, and this sender sends again
/// what failed. That one is given up `owed_for` after the first time this
/// was asked of it, which `until` keeps.
fn gives_up(stop: &AtomicBool, asked_again: bool, until: &mut Option<Instant>, owed_for: Duration) -> bool {
    if !stop.load(Relaxed) {
        return false;
    }
    !asked_again || Instant::now() >= *until.get_or_insert_with(|| Instant::now() + owed_for)
}

/// Whether the server has ended the connection, looked for over a few
/// milliseconds: a request refused because its connection is going away is
/// answered a moment before the connection is seen to be closed.
async fn ended(conn: &Conn) -> bool {
    for _ in 0..20 {
        if conn.is_closed() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    conn.is_closed()
}

/// The request of `frame` as it was before the payload file compressed it.
fn plain(stored: Encoding, frame: Frame) -> Result<Frame> {
    match stored {
        Encoding::Identity => Ok(frame),
        Encoding::Zstd => {
            let raw = zstd::bulk::decompress(&frame.body, frame.raw_len as usize).context("decompress a request of the payload file")?;
            Ok(Frame { body: Bytes::from(raw), rows: frame.rows, raw_len: frame.raw_len })
        }
        Encoding::Gzip => bail!("--plain reads a payload file stored plain or as zstd"),
    }
}

/// The request of `frame` with its times moved to now, encoded as the file's requests are.
fn retimed(signal: crate::batch::Signal, encoding: Encoding, frame: Frame, within_ns: Option<u64>) -> Result<Frame> {
    let mut raw = match encoding {
        Encoding::Identity => frame.body.to_vec(),
        Encoding::Zstd => zstd::bulk::decompress(&frame.body, frame.raw_len as usize).context("decompress a request of the payload file")?,
        Encoding::Gzip => bail!("--times-now reads a payload file stored plain or as zstd"),
    };
    let mut offsets = Vec::new();
    crate::retime::time_offsets(signal, &raw, &mut offsets).with_context(|| format!("a request of the payload file is no export request of {signal}"))?;
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |since| since.as_nanos() as u64);
    crate::retime::to_now_within(&mut raw, &offsets, now, within_ns);
    Ok(Frame { body: Bytes::from(compress(encoding, &raw)?), rows: frame.rows, raw_len: frame.raw_len })
}

/// The outcome of one request, as far as retrying goes.
enum Outcome {
    Accepted,
    /// Not taken for now, and to be sent again: the status and the
    /// server's words, and the wait it asked for where it named one.
    Busy {
        why: String,
        asked: Option<Duration>,
    },
    Refused(String),
}

async fn send(conn: &mut Conn, target: &str, routes: (&str, &str), headers: &[(&'static str, String)], name: Option<&str>, frame: &Frame, (encoding, form): (Encoding, Form)) -> Result<Outcome> {
    // The request's own name goes with the headers of every request.
    let headers = headers.iter().map(|(header, value)| (*header, value.as_str())).chain(name.map(|name| (crate::server::KEY_HEADER, name)));
    match conn {
        Conn::Http1(sender) => {
            let mut req = Request::post(routes.0).header(HOST, target).header(CONTENT_TYPE, form.content_type());
            for (header, value) in headers {
                req = req.header(header, value);
            }
            if let Some(enc) = encoding.header() {
                req = req.header(CONTENT_ENCODING, enc);
            }
            let resp = sender.send_request(req.body(Full::new(frame.body.clone()))?).await?;
            let (status, wait) = (resp.status(), resp.headers().get(RETRY_AFTER).cloned());
            let body = resp.into_body().collect().await?.to_bytes();
            Ok(match status {
                StatusCode::OK => Outcome::Accepted,
                // What a server answers that will not take the request for
                // now, with the seconds it asks its sender to wait.
                StatusCode::TOO_MANY_REQUESTS | StatusCode::SERVICE_UNAVAILABLE => Outcome::Busy {
                    why: refusal(&status.to_string(), &String::from_utf8_lossy(&body)),
                    asked: wait.and_then(|wait| wait.to_str().ok()?.trim().parse::<f64>().ok()).and_then(|secs| Duration::try_from_secs_f64(secs).ok()),
                },
                other => Outcome::Refused(refusal(&other.to_string(), &String::from_utf8_lossy(&body))),
            })
        }
        Conn::Http2(sender) => {
            // gRPC message framing: compressed flag, big-endian length, body.
            let mut body = BytesMut::with_capacity(5 + frame.body.len());
            body.put_u8((encoding != Encoding::Identity) as u8);
            body.put_u32(frame.body.len() as u32);
            body.put_slice(&frame.body);
            let mut req = Request::post(format!("http://{target}{}", routes.1))
            .header(CONTENT_TYPE, "application/grpc")
            .header("te", "trailers");
            for (header, value) in headers {
                req = req.header(header, value);
            }
            if let Some(enc) = encoding.header() {
                req = req.header("grpc-encoding", enc);
            }
            let resp = sender.send_request(req.body(Full::new(body.freeze()))?).await?;
            let (http, headers) = (resp.status(), resp.headers().clone());
            let collected = resp.into_body().collect().await?;
            // The status and the server's words are in the trailers, or in
            // the headers of an answer that is nothing else.
            let said = |name: &str| collected.trailers().and_then(|trailers| trailers.get(name)).or_else(|| headers.get(name));
            let words = said("grpc-message").map(|words| percent_decoded(words.as_bytes())).unwrap_or_default();
            // The RetryInfo among the details of the status, where there
            // is one, and the wait it asks for.
            let retry = || said("grpc-status-details-bin").and_then(|details| retry_info(details.as_bytes()));
            Ok(match said("grpc-status").and_then(|status| status.to_str().ok()) {
                Some("0") => Outcome::Accepted,
                // UNAVAILABLE is what a server answers that has no room
                // for now. RESOURCE_EXHAUSTED is a refusal, as of a message
                // over the server's limit, unless the answer says the
                // request may be sent again, which OTLP has it say with a
                // RetryInfo.
                Some("14") => Outcome::Busy { why: refusal("gRPC status 14 UNAVAILABLE", &words), asked: retry().flatten() },
                Some("8") if retry().is_some() => Outcome::Busy { why: refusal("gRPC status 8 RESOURCE_EXHAUSTED", &words), asked: retry().flatten() },
                Some(code) => Outcome::Refused(refusal(&format!("gRPC status {code}{}", grpc_name(code)), &words)),
                None => Outcome::Refused(refusal(&format!("no gRPC status, HTTP {http}"), &words)),
            })
        }
    }
}

/// What a refusal is said and counted as: the status and the server's
/// words, on one line and no longer than one.
fn refusal(status: &str, words: &str) -> String {
    let words: String = words.split_whitespace().collect::<Vec<_>>().join(" ").chars().take(200).collect();
    match words.is_empty() {
        true => status.to_string(),
        false => format!("{status}: {words}"),
    }
}

/// The name of a gRPC status code, with a space before it.
fn grpc_name(code: &str) -> &'static str {
    match code {
        "1" => " CANCELLED",
        "2" => " UNKNOWN",
        "3" => " INVALID_ARGUMENT",
        "4" => " DEADLINE_EXCEEDED",
        "5" => " NOT_FOUND",
        "6" => " ALREADY_EXISTS",
        "7" => " PERMISSION_DENIED",
        "8" => " RESOURCE_EXHAUSTED",
        "9" => " FAILED_PRECONDITION",
        "10" => " ABORTED",
        "11" => " OUT_OF_RANGE",
        "12" => " UNIMPLEMENTED",
        "13" => " INTERNAL",
        "14" => " UNAVAILABLE",
        "15" => " DATA_LOSS",
        "16" => " UNAUTHENTICATED",
        _ => "",
    }
}

/// A `grpc-message` as it was before it was written into a header: the
/// bytes a header may not hold are sent as `%` and two hexadecimal digits.
fn percent_decoded(said: &[u8]) -> String {
    let hex = |at: usize| said.get(at).and_then(|byte| (*byte as char).to_digit(16)).map(|digit| digit as u8);
    let (mut bytes, mut at) = (Vec::with_capacity(said.len()), 0);
    while at < said.len() {
        match (said[at], hex(at + 1), hex(at + 2)) {
            (b'%', Some(high), Some(low)) => {
                bytes.push(high << 4 | low);
                at += 3;
            }
            (byte, ..) => {
                bytes.push(byte);
                at += 1;
            }
        }
    }
    String::from_utf8_lossy(&bytes).into_owned()
}

/// A field of a protobuf message: a number, or bytes.
#[derive(Clone, Copy)]
enum Field<'a> {
    Number(u64),
    Bytes(&'a [u8]),
}

/// The fields of a protobuf message with their numbers, as far as it can
/// be read; those of a fixed width are passed over.
fn fields(mut rest: &[u8]) -> Vec<(u64, Field<'_>)> {
    fn varint(rest: &mut &[u8]) -> Option<u64> {
        let mut value = 0u64;
        for shift in (0..64).step_by(7) {
            let read: &[u8] = *rest;
            let (byte, more) = read.split_first()?;
            *rest = more;
            value |= u64::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                return Some(value);
            }
        }
        None
    }
    fn taken<'a>(rest: &mut &'a [u8], len: u64) -> Option<&'a [u8]> {
        let read: &'a [u8] = *rest;
        let len = usize::try_from(len).ok().filter(|len| *len <= read.len())?;
        let (taken, more) = read.split_at(len);
        *rest = more;
        Some(taken)
    }
    let mut found = Vec::new();
    while let Some(key) = varint(&mut rest) {
        match key & 7 {
            0 => match varint(&mut rest) {
                Some(value) => found.push((key >> 3, Field::Number(value))),
                None => break,
            },
            2 => match varint(&mut rest).and_then(|len| taken(&mut rest, len)) {
                Some(bytes) => found.push((key >> 3, Field::Bytes(bytes))),
                None => break,
            },
            1 if taken(&mut rest, 8).is_some() => {}
            5 if taken(&mut rest, 4).is_some() => {}
            _ => break,
        }
    }
    found
}

/// The first field of a number that is bytes, and the first that is a
/// number.
fn bytes_at<'a>(fields: &[(u64, Field<'a>)], wanted: u64) -> Option<&'a [u8]> {
    fields.iter().find_map(|(number, field)| match field {
        Field::Bytes(bytes) if *number == wanted => Some(*bytes),
        _ => None,
    })
}

fn number_at(fields: &[(u64, Field<'_>)], wanted: u64) -> Option<u64> {
    fields.iter().find_map(|(number, field)| match field {
        Field::Number(value) if *number == wanted => Some(*value),
        _ => None,
    })
}

/// Whether the details of a gRPC status (`grpc-status-details-bin`, which
/// is base64) hold a `RetryInfo`, and the wait it asks for where it names
/// one: with a RetryInfo a server that answers RESOURCE_EXHAUSTED says the
/// request may be sent again.
fn retry_info(details: &[u8]) -> Option<Option<Duration>> {
    let mut bytes = Vec::with_capacity(details.len());
    let (mut held, mut bits) = (0u32, 0u32);
    for &letter in details {
        let six = match letter {
            b'A'..=b'Z' => letter - b'A',
            b'a'..=b'z' => letter - b'a' + 26,
            b'0'..=b'9' => letter - b'0' + 52,
            b'+' | b'-' => 62,
            b'/' | b'_' => 63,
            _ => continue,
        };
        held = (held << 6 | u32::from(six)) & 0xffff;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            bytes.push((held >> bits) as u8);
        }
    }
    // The details of a google.rpc.Status (3) are each the name of a type
    // (1) and a message of that type (2). A RetryInfo is a wait (1), which
    // is seconds (1) and nanoseconds (2).
    fields(&bytes).into_iter().find_map(|(number, field)| {
        let detail = match field {
            Field::Bytes(detail) if number == 3 => fields(detail),
            _ => return None,
        };
        if !bytes_at(&detail, 1).is_some_and(|name| name.ends_with(b"google.rpc.RetryInfo")) {
            return None;
        }
        Some(bytes_at(&detail, 2).and_then(|info| bytes_at(&fields(info), 1)).map(|wait| {
            let wait = fields(wait);
            // Seconds below zero are no wait.
            let secs = number_at(&wait, 1).filter(|secs| *secs <= i64::MAX as u64).unwrap_or(0);
            Duration::new(secs, number_at(&wait, 2).unwrap_or(0).min(999_999_999) as u32)
        }))
    })
}

async fn fetch_body(target: &str) -> Result<Bytes> {
    let stream = TcpStream::connect(target).await?;
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream)).await?;
    tokio::spawn(conn);
    let req = Request::get("/stats").header(HOST, target).body(Empty::<Bytes>::new())?;
    let resp = sender.send_request(req).await?;
    Ok(resp.into_body().collect().await?.to_bytes())
}

async fn fetch_stats(target: &str) -> Result<Snapshot> {
    Ok(serde_json::from_slice(&fetch_body(target).await?)?)
}

/// What a server's `/stats` may say besides its counts: how long it waits
/// before it merges what a table gone quiet has waiting. A server before
/// 1.0.1 does not say it.
#[derive(Deserialize)]
struct Says {
    merge_quiet_ms: Option<u64>,
}

/// A look at the server while it is waited for: its statistics and its
/// wait before it merges a quiet table, where it says that. Nothing when
/// it has not answered in ten seconds.
async fn look(target: &str) -> Option<(Snapshot, Option<u64>)> {
    let body = tokio::time::timeout(Duration::from_secs(10), fetch_body(target)).await.ok()?.ok()?;
    let says: Says = serde_json::from_slice(&body).ok()?;
    Some((serde_json::from_slice(&body).ok()?, says.merge_quiet_ms))
}

/// How often a wait looks at the server, how often it says what it waits
/// for, and how long a server may leave `/stats` unanswered before the
/// wait for its merges is given up.
const POLL: Duration = Duration::from_millis(100);
const TOLD_EVERY: Duration = Duration::from_secs(10);
const AWAY_MOST: Duration = Duration::from_secs(60);

/// What a look at a server's statistics says of its merges.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Merges {
    /// Merges under way, of rows just written and of old files, and the
    /// rows of merges that are due and have not begun or wait for a place,
    /// and of those under way.
    under_way: u64,
    waiting_rows: u64,
    rows_under_way: u64,
    /// Rows committed, merges whose files are in the table (those of old
    /// files and folds among them), and merges that failed.
    rows: u64,
    ended: u64,
    failed: u64,
    /// Merges that failed and wait to be made again, where the server
    /// says them.
    after_failure: u64,
}

impl Merges {
    fn of(stats: &Snapshot) -> Self {
        Merges {
            under_way: stats.merges_in_flight + stats.old_merges_in_flight,
            waiting_rows: stats.old_rows_waiting,
            rows_under_way: stats.merge_rows_under_way,
            rows: stats.rows_committed,
            ended: stats.merges + stats.old_merges + stats.folds,
            failed: stats.merge_failures,
            after_failure: stats.merges_waiting_after_failure,
        }
    }

    /// Whether the server says it has merges to do.
    fn owed(&self) -> bool {
        self.under_way > 0 || self.waiting_rows > 0 || self.rows_under_way > 0 || self.after_failure > 0
    }
}

/// What is added to a server's own waits for the time a look and a plan
/// take.
const REST_MARGIN: Duration = Duration::from_millis(if cfg!(test) { 100 } else { 5000 });

/// How long a server's committed rows must have been as many as they are,
/// and how long it must have had no merge under way or waiting and none
/// ended, before its table is taken to be at rest.
///
/// A server looks at its table once between two commits (`pace_ms`, its
/// commit interval or longer, as it says). With no rows committed for its
/// quiet wait (`quiet_ms`, where it says it; its default where it does not,
/// and zero where it never does this) it begins at such a look the merges
/// of what the policy had wait for more; and at the look after a merge has
/// ended, the merges that one left to do. So nothing under way is rest
/// only once the quiet wait and two such looks have passed since the last
/// commit, and two looks since the last merge ended. A merge that failed
/// waits to be made again, and a server says how many do
/// (`merges_waiting_after_failure`): those are merges it has to do. A
/// server of 1.0.1 or before does not say it, and began a merge again
/// half a minute at the most after one had failed
/// ([`AFTER_FAILURE_UNSAID`]): once one has failed, the rest has to last
/// that much longer.
fn holds(quiet_ms: Option<u64>, pace_ms: u64, failed: bool) -> (Duration, Duration) {
    let pace = match pace_ms {
        0 => Duration::from_secs_f64(crate::engine::COMMIT_INTERVAL_SECS),
        ms => Duration::from_millis(ms),
    };
    let looks = 2 * pace + REST_MARGIN;
    let quiet = quiet_ms.map_or(Duration::from_secs_f64(crate::engine::MERGE_QUIET_SECS), Duration::from_millis);
    (quiet + looks, if failed { looks + AFTER_FAILURE_UNSAID } else { looks })
}

/// The longest a server that does not say its merges waiting after a
/// failure had one wait.
const AFTER_FAILURE_UNSAID: Duration = Duration::from_secs(30);

/// How a wait for a server's merges went.
struct Settle {
    /// Whether the table was at rest in the time allowed, and why not
    /// where it was not.
    done: bool,
    why: Option<String>,
    /// When the server was first seen with no merge of rows just written
    /// under way, in seconds of the load, and that look.
    merged: Option<(f64, Snapshot)>,
    /// When the rest that lasted began, and that look: the last merge was
    /// in the table then.
    rest: Option<(f64, Snapshot)>,
    /// The last look, how long the wait was, and the merges ended in it.
    last: Option<Snapshot>,
    waited: f64,
    merges: Option<u64>,
}

/// Wait for a server's merges to leave its table at rest, `limit` at the
/// most: see [`holds`]. `look` asks the server; `started` is when the load
/// began, which the times told are counted from.
fn settle(mut look: impl FnMut() -> Option<(Snapshot, Option<u64>)>, started: Instant, limit: Duration) -> Settle {
    let from = Instant::now();
    let (mut merged, mut last): (Option<(f64, Snapshot)>, Option<Snapshot>) = (None, None);
    // What the first look said; the rows committed, and since when they
    // have been that many; the rest under way: what the server said when
    // it began, when that was, and the look.
    let mut began: Option<Merges> = None;
    let mut rows: Option<(u64, Instant)> = None;
    let mut rest: Option<(Merges, Instant, f64, Snapshot)> = None;
    // Since when the server has not answered, and when this last said what
    // it waits for.
    let mut away: Option<Instant> = None;
    let mut told = Instant::now();
    let why = loop {
        let at = started.elapsed().as_secs_f64();
        match look() {
            Some((stats, quiet_ms)) => {
                away = None;
                let now = Merges::of(&stats);
                let first = *began.get_or_insert(now);
                if merged.is_none() && stats.merges_in_flight == 0 {
                    merged = Some((at, stats.clone()));
                }
                if rows.map(|(rows, _)| rows) != Some(now.rows) {
                    rows = Some((now.rows, Instant::now()));
                }
                if now.owed() {
                    rest = None;
                } else if rest.as_ref().map(|(said, ..)| *said) != Some(now) {
                    rest = Some((now, Instant::now(), at, stats.clone()));
                }
                let (quiet, lasts) = holds(quiet_ms, stats.commit_pace_ms, now.failed > first.failed);
                let rested = matches!((&rows, &rest), (Some((_, rows_at)), Some((_, rest_at, ..))) if rows_at.elapsed() >= quiet && rest_at.elapsed() >= lasts);
                if told.elapsed() >= TOLD_EVERY {
                    eprintln!(
                        "[{at:>5.0}s] waiting for the merges: {} under way, {} rows of merges waiting, {} ended since the commit; at rest with none for {:.0} s and no rows committed for {:.0} s",
                        now.under_way,
                        now.waiting_rows,
                        now.ended.saturating_sub(first.ended),
                        lasts.as_secs_f64(),
                        quiet.as_secs_f64(),
                    );
                    told = Instant::now();
                }
                last = Some(stats);
                if rested {
                    break None;
                }
            }
            None => {
                // What it would say is not known: no rest is counted.
                rest = None;
                if away.get_or_insert_with(Instant::now).elapsed() >= AWAY_MOST {
                    break Some(format!("the server has not answered /stats for {} s: its merges are not waited for", AWAY_MOST.as_secs()));
                }
            }
        }
        if from.elapsed() >= limit {
            let said = match (&last, &began) {
                (Some(stats), Some(first)) => {
                    let now = Merges::of(stats);
                    format!("{} merges under way, {} rows of merges waiting, {} merges ended since the commit", now.under_way, now.waiting_rows, now.ended.saturating_sub(first.ended))
                }
                _ => "the server did not answer /stats".to_string(),
            };
            break Some(format!("the server's merges had not left the table at rest {} s after the commit (--wait-merged-secs): {said}", limit.as_secs_f64()));
        }
        std::thread::sleep(POLL);
    };
    let merges = match (&began, &last) {
        (Some(first), Some(stats)) => Some(Merges::of(stats).ended.saturating_sub(first.ended)),
        _ => None,
    };
    Settle { done: why.is_none(), why, merged, rest: rest.map(|(_, _, at, stats)| (at, stats)), last, waited: from.elapsed().as_secs_f64(), merges }
}

fn percentile(sorted: &[u32], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[idx] as f64 / 1000.0
}

pub fn run_loadgen(args: LoadgenArgs) -> Result<()> {
    if args.payloads.is_none() && args.parquet.is_none() {
        bail!("give --payloads or --parquet");
    }
    let stop = Arc::new(AtomicBool::new(false));
    let counters = Arc::new(Counters::default());
    let (tx, rx) = flume::bounded::<Frame>(args.connections * 2);
    let mut producers = Vec::new();
    let encoding;
    // What the payload file stores its requests as, where they are to be sent plain.
    let stored;
    let form;
    let mode;
    // How many requests refused one after another end the sender.
    let refused_run;

    if let Some(path) = &args.payloads {
        let file = Arc::new(PayloadFile::open_any(path)?);
        if file.is_empty() {
            bail!("payload file has no frames");
        }
        if args.plain && file.encoding == Encoding::Gzip {
            bail!("--plain reads a payload file stored plain or as zstd");
        }
        stored = args.plain.then_some(file.encoding);
        encoding = if args.plain { Encoding::Identity } else { file.encoding };
        form = file.form;
        // gRPC carries protobuf, and the times of a request are moved in its protobuf.
        if form != Form::Protobuf && (args.grpc || args.times_now) {
            bail!("{} holds its requests as {}, which are sent over HTTP and as they are: not with --grpc or --times-now", path.display(), form.name());
        }
        if args.times_within_secs.is_some() && !args.times_now {
            bail!("--times-within-secs says how near --times-now leaves a request's times: give --times-now");
        }
        mode = match (args.times_now, args.times_within_secs) {
            (true, Some(_)) => "replay, times at now and near it",
            (true, None) => "replay, times at now",
            (false, _) => "replay",
        };
        let (stop, tx) = (stop.clone(), tx.clone());
        let (looping, max_rows) = (args.seconds.is_some(), args.max_rows);
        let (part, parts) = match &args.part {
            Some(part) => {
                let parsed = part.split_once('/').and_then(|(part, parts)| Some((part.parse::<usize>().ok()?, parts.parse::<usize>().ok()?)));
                match parsed {
                    Some((part, parts)) if part >= 1 && part <= parts => (part - 1, parts),
                    _ => bail!("--part is given as 2/3, the second of three, not {part}"),
                }
            }
            None => (0, 1),
        };
        refused_run = (part..file.len()).step_by(parts).count().clamp(1, REFUSED_RUN) as u64;
        producers.push(std::thread::spawn(move || -> Result<()> {
            let mut sent = 0u64;
            'outer: loop {
                for i in (part..file.len()).step_by(parts) {
                    if stop.load(Relaxed) || max_rows.is_some_and(|m| sent >= m) {
                        break 'outer;
                    }
                    let frame = file.frame(i);
                    sent += frame.rows as u64;
                    if tx.send(frame).is_err() {
                        break 'outer;
                    }
                }
                if !looping && max_rows.is_none() {
                    break;
                }
            }
            Ok(())
        }));
    } else {
        let source = Arc::new(SourceFile::open(args.parquet.as_ref().unwrap())?);
        if args.times_now {
            bail!("--times-now moves the times of a payload file's requests: give --payloads");
        }
        if args.plain {
            bail!("--plain sends a payload file's requests uncompressed: give --payloads, or leave --encoding at none");
        }
        stored = None;
        encoding = args.encoding;
        form = Form::Protobuf;
        mode = "convert";
        refused_run = REFUSED_RUN as u64;
        let next = Arc::new(AtomicUsize::new(args.first_row_group));
        let budget = Arc::new(AtomicU64::new(0));
        for _ in 0..args.converters.max(1) {
            let (source, next, budget, stop, tx) = (source.clone(), next.clone(), budget.clone(), stop.clone(), tx.clone());
            let (batch_rows, max_rows) = (args.batch_rows, args.max_rows);
            producers.push(std::thread::spawn(move || -> Result<()> {
                let mut conv = Converter::new();
                loop {
                    let rg = next.fetch_add(1, Relaxed);
                    if rg >= source.row_groups() || stop.load(Relaxed) {
                        return Ok(());
                    }
                    let mut failed = None;
                    source.convert_row_group(rg, batch_rows, &mut conv, |payload, rows| {
                        if stop.load(Relaxed) {
                            return false;
                        }
                        if let Some(max) = max_rows {
                            if budget.fetch_add(rows as u64, Relaxed) >= max {
                                stop.store(true, Relaxed);
                                return false;
                            }
                        }
                        let raw_len = payload.len() as u32;
                        let body = if encoding == Encoding::Identity { Ok(payload) } else { compress(encoding, &payload) };
                        match body {
                            Ok(body) => tx.send(Frame { body: Bytes::from(body), rows, raw_len }).is_ok(),
                            Err(err) => {
                                failed = Some(err);
                                false
                            }
                        }
                    })?;
                    if let Some(err) = failed {
                        return Err(err);
                    }
                }
            }));
        }
    }
    drop(tx);

    let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(args.client_threads.max(1)).enable_all().build()?;
    let target = args.target.clone();
    // The waits go by the server's own counts: where it does not say them
    // nothing is sent that could not be waited for.
    let wait_committed = args.wait_committed || args.wait_merged;
    let before = match rt.block_on(fetch_stats(&target)) {
        Ok(before) => Some(before),
        Err(err) if wait_committed => bail!("{target} did not answer /stats, which --wait-committed and --wait-merged go by: {err:#}"),
        Err(_) => None,
    };
    let cpu_before = cpu_seconds();
    let started = Instant::now();

    // Progress line once a second.
    let progress_stop = Arc::new(AtomicBool::new(false));
    let progress = {
        let (counters, progress_stop) = (counters.clone(), progress_stop.clone());
        std::thread::spawn(move || {
            let (mut last_rows, mut last_bytes, mut last) = (0u64, 0u64, Instant::now());
            loop {
                // A second, or until the sending is over: the thread is
                // woken then, so that the sender does not end a second late.
                let tick = Instant::now();
                while tick.elapsed() < Duration::from_secs(1) && !progress_stop.load(Relaxed) {
                    std::thread::park_timeout(Duration::from_secs(1).saturating_sub(tick.elapsed()));
                }
                if progress_stop.load(Relaxed) {
                    break;
                }
                let (rows, bytes) = (counters.rows.load(Relaxed), counters.raw_bytes.load(Relaxed));
                let dt = last.elapsed().as_secs_f64();
                eprintln!(
                    "[{:>5.0}s] sent {:>9.0} rows/s {:>7.1} MB/s  total {} rows  errors {}",
                    started.elapsed().as_secs_f64(),
                    (rows - last_rows) as f64 / dt,
                    (bytes - last_bytes) as f64 / 1e6 / dt,
                    rows,
                    counters.errors.load(Relaxed),
                );
                (last_rows, last_bytes, last) = (rows, bytes, Instant::now());
            }
        })
    };

    if let Some(secs) = args.seconds {
        let stop = stop.clone();
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_secs_f64(secs));
            stop.store(true, Relaxed);
        });
    }

    // Rows whose turn has been given out, where the sender is held to a rate.
    let pace = args.rows_per_second.filter(|rate| *rate > 0.0).map(|rate| (rate, Arc::new(AtomicU64::new(0))));
    // What this sender's requests are named by, each with its number, where
    // they are named: no two senders', and no two requests of this one.
    let names = (!args.unnamed_requests).then(|| (uuid::Uuid::now_v7().simple().to_string(), Arc::new(AtomicU64::new(0))));
    // What the server refused requests with, and whether it refused so
    // many in a row that the sender stopped.
    let (refusals, all_refused) = (Arc::new(Refusals::default()), Arc::new(AtomicBool::new(false)));
    // What the server answered requests it would not take for now, and
    // whether one was given up; how long one is sent again before it is,
    // which is not while a load's time runs: that ends the sending itself.
    let (send_agains, gave_up) = (Arc::new(SendAgains::default()), Arc::new(AtomicBool::new(false)));
    let send_again_for = (args.send_again_secs > 0.0).then(|| Duration::try_from_secs_f64(args.send_again_secs).unwrap_or(Duration::MAX));
    let timed = args.seconds.is_some();
    let mut latencies: Vec<u32> = rt.block_on(async {
        let mut tasks = Vec::new();
        for n in 0..args.connections {
            let (rx, counters, target, stop, names) = (rx.clone(), counters.clone(), target.clone(), stop.clone(), names.clone());
            let (refusals, all_refused) = (refusals.clone(), all_refused.clone());
            let (send_agains, gave_up) = (send_agains.clone(), gave_up.clone());
            // The table or the workspace this connection's requests name,
            // and the token they bear.
            let named: Option<(&'static str, String)> = match (args.tables.is_empty(), args.workspaces.is_empty()) {
                (false, _) => Some((crate::server::TABLE_HEADER, args.tables[n % args.tables.len()].clone())),
                (true, false) => Some((crate::server::WORKSPACE_HEADER, args.workspaces[n % args.workspaces.len()].clone())),
                (true, true) => None,
            };
            let headers: Vec<(&'static str, String)> = named.into_iter().chain(args.token.as_ref().map(|token| ("authorization", format!("Bearer {token}")))).collect();
            let pace = pace.clone();
            let (grpc, routes, retry_failed) = (args.grpc, args.shape.routes(), args.retry_failed);
            let (times_now, signal) = (args.times_now, args.shape.signal());
            let within_ns = args.times_within_secs.map(|secs| (secs.max(0.0) * 1e9) as u64);
            let limit = (args.request_timeout_secs > 0.0).then(|| Duration::from_secs_f64(args.request_timeout_secs));
            tasks.push(tokio::spawn(async move {
                let mut lat: Vec<u32> = Vec::new();
                let mut conn = connect(&target, grpc).await?;
                while let Ok(frame) = rx.recv_async().await {
                    // The server takes none of them, or a request has
                    // been given up: what was made ready to be sent is not
                    // sent.
                    if all_refused.load(Relaxed) || gave_up.load(Relaxed) {
                        continue;
                    }
                    if let Some((rate, given)) = &pace {
                        let due = given.fetch_add(frame.rows as u64, Relaxed) as f64 / rate;
                        let now = started.elapsed().as_secs_f64();
                        if due > now {
                            tokio::time::sleep(Duration::from_secs_f64(due - now)).await;
                        }
                    }
                    // When its turn has come, so that now is when it is sent.
                    let frame = match stored {
                        Some(stored) => plain(stored, frame)?,
                        None => frame,
                    };
                    let frame = if times_now { retimed(signal, encoding, frame, within_ns)? } else { frame };
                    // Named once: sent again, it is the same request.
                    let name = names.as_ref().map(|(sender, next)| format!("{sender}-{}", next.fetch_add(1, Relaxed)));
                    let name = name.as_deref();
                    let (mut attempt, mut sent_again) = (0u32, false);
                    // When the request was sent that the server first
                    // would not take for now.
                    let mut not_taken_since: Option<Instant> = None;
                    // Sent, with no answer to it: the server may have taken
                    // it. And, past the load's time, until when a sender
                    // that sends again goes on asking for that answer.
                    let (mut owed, mut owed_until) = (false, None);
                    loop {
                        // A server ends a connection at an age it chooses,
                        // after answering what was under way on it.
                        if conn.is_closed() {
                            counters.reconnects.fetch_add(1, Relaxed);
                            conn = loop {
                                match connect(&target, grpc).await {
                                    Ok(conn) => break conn,
                                    // The load's time is up: a request
                                    // not sent yet is not started.
                                    Err(_) if gives_up(&stop, retry_failed && owed, &mut owed_until, OWED_FOR) => {
                                        counters.unanswered.fetch_add(u64::from(owed), Relaxed);
                                        return Ok(lat);
                                    }
                                    // The server is away: wait for it.
                                    Err(_) if retry_failed => tokio::time::sleep(Duration::from_millis(50)).await,
                                    Err(err) => {
                                        counters.unanswered.fetch_add(u64::from(owed), Relaxed);
                                        return Err(err);
                                    }
                                }
                            };
                        }
                        let t = Instant::now();
                        let answer = match limit {
                            Some(limit) => match tokio::time::timeout(limit, send(&mut conn, &target, routes, &headers, name, &frame, (encoding, form))).await {
                                Ok(answer) => answer,
                                Err(_) => {
                                    counters.timed_out.fetch_add(1, Relaxed);
                                    Err(anyhow!("no answer in {} s", limit.as_secs_f64()))
                                }
                            },
                            None => send(&mut conn, &target, routes, &headers, name, &frame, (encoding, form)).await,
                        };
                        match answer {
                            Ok(Outcome::Accepted) => {
                                lat.push(t.elapsed().as_micros().min(u32::MAX as u128) as u32);
                                counters.rows.fetch_add(frame.rows as u64, Relaxed);
                                counters.requests.fetch_add(1, Relaxed);
                                counters.raw_bytes.fetch_add(frame.raw_len as u64, Relaxed);
                                counters.wire_bytes.fetch_add(frame.body.len() as u64, Relaxed);
                                if counters.refused_run.load(Relaxed) != 0 {
                                    counters.refused_run.store(0, Relaxed);
                                }
                                break;
                            }
                            // Not taken for now: the same request
                            // again, after a wait of the sender's own.
                            // Each kind of such answer is said once.
                            Ok(Outcome::Busy { why, asked }) => {
                                counters.retries.fetch_add(1, Relaxed);
                                if send_agains.count(&why, asked) {
                                    let asked = asked.map(|asked| format!(", and asks for a wait of {} s", asked.as_secs_f64())).unwrap_or_default();
                                    eprintln!("request not taken for now: {why}{asked} (said this once; each such answer is counted, and the request sent again)");
                                }
                                // Not without end, where the load's time
                                // does not end the sending.
                                let since = *not_taken_since.get_or_insert(t);
                                if send_again_for.is_some_and(|most| (!timed || stop.load(Relaxed)) && since.elapsed() >= most) {
                                    counters.unanswered.fetch_add(1, Relaxed);
                                    counters.given_up.fetch_add(1, Relaxed);
                                    if !gave_up.swap(true, Relaxed) {
                                        eprintln!(
                                            "a request has been sent again for {:.1} s and the server has not taken it: it is given up (--send-again-secs), and no other is started",
                                            since.elapsed().as_secs_f64()
                                        );
                                        stop.store(true, Relaxed);
                                    }
                                    return Ok(lat);
                                }
                                attempt += 1;
                                tokio::time::sleep(Duration::from_millis(20 * u64::from(attempt.min(50)))).await;
                            }
                            // Refused for good: it is counted, said the
                            // first time the server answers so, and not
                            // sent again.
                            Ok(Outcome::Refused(why)) => {
                                counters.errors.fetch_add(1, Relaxed);
                                counters.refused.fetch_add(1, Relaxed);
                                if refusals.count(&why) {
                                    eprintln!("request refused: {why} (said this once; each request refused is counted)");
                                }
                                // Every request for as long as a round of
                                // the file: the server takes none of them.
                                if counters.refused_run.fetch_add(1, Relaxed) + 1 >= refused_run && !all_refused.swap(true, Relaxed) {
                                    eprintln!("the server has refused {refused_run} requests one after another and taken none between: no more are sent");
                                    stop.store(true, Relaxed);
                                }
                                break;
                            }
                            // Sent as the server was ending the connection,
                            // and not acknowledged: once more on another.
                            Err(_) if !sent_again && !stop.load(Relaxed) && ended(&conn).await => {
                                (sent_again, owed) = (true, true);
                                counters.resent.fetch_add(1, Relaxed);
                            }
                            Err(err) => {
                                owed = true;
                                if counters.errors.fetch_add(1, Relaxed) == 0 {
                                    eprintln!("request failed: {err:#}");
                                }
                                if gives_up(&stop, retry_failed, &mut owed_until, OWED_FOR) {
                                    counters.unanswered.fetch_add(1, Relaxed);
                                    return Ok::<_, anyhow::Error>(lat);
                                }
                                if retry_failed {
                                    // It was not acknowledged: the same
                                    // request again once the server
                                    // answers, past the load's time too.
                                    counters.retries.fetch_add(1, Relaxed);
                                    conn = loop {
                                        tokio::time::sleep(Duration::from_millis(50)).await;
                                        if let Ok(conn) = connect(&target, grpc).await {
                                            break conn;
                                        }
                                        if gives_up(&stop, true, &mut owed_until, OWED_FOR) {
                                            counters.unanswered.fetch_add(1, Relaxed);
                                            return Ok(lat);
                                        }
                                    };
                                    continue;
                                }
                                counters.unanswered.fetch_add(1, Relaxed);
                                conn = connect(&target, grpc).await?;
                                break;
                            }
                        }
                    }
                }
                Ok(lat)
            }));
        }
        let mut all = Vec::new();
        for task in tasks {
            match task.await {
                Ok(Ok(lat)) => all.extend(lat),
                Ok(Err(err)) => {
                    counters.lost.fetch_add(1, Relaxed);
                    eprintln!("connection ended: {err:#}");
                }
                Err(err) => {
                    counters.lost.fetch_add(1, Relaxed);
                    eprintln!("connection task failed: {err}");
                }
            }
        }
        all
    });
    let send_seconds = started.elapsed().as_secs_f64();
    let at_send_end = rt.block_on(fetch_stats(&target)).ok();
    stop.store(true, Relaxed);
    drop(rx);
    for p in producers {
        p.join().map_err(|_| anyhow!("producer thread panicked"))??;
    }
    // The line a second is of the sending, which is over: the waits say
    // what they wait for.
    progress_stop.store(true, Relaxed);
    progress.thread().unpark();
    let rows = counters.rows.load(Relaxed);

    // Wait for the table to hold everything that was acknowledged.
    let mut committed_seconds = None;
    let mut not_committed = None;
    let mut after = None;
    if let Some(before) = &before {
        let target_rows = before.rows_committed + rows;
        let (from, limit) = (Instant::now(), Duration::try_from_secs_f64(args.wait_committed_secs.max(0.0)).unwrap_or(Duration::MAX));
        let mut told = Instant::now();
        loop {
            let stats = rt.block_on(look(&target)).map(|(stats, _)| stats);
            let done = stats.as_ref().is_some_and(|s| s.rows_committed >= target_rows);
            after = stats.or(after);
            if !wait_committed {
                break;
            }
            if done {
                committed_seconds = Some(started.elapsed().as_secs_f64());
                break;
            }
            let has = match &after {
                Some(stats) => format!("has committed {} of them", stats.rows_committed.saturating_sub(before.rows_committed)),
                None => "has not answered /stats".to_string(),
            };
            if from.elapsed() >= limit {
                not_committed = Some(format!("the {rows} rows acknowledged were not all committed {} s after the last of them (--wait-committed-secs): the server {has}", limit.as_secs_f64()));
                break;
            }
            if told.elapsed() >= TOLD_EVERY {
                eprintln!("[{:>5.0}s] waiting for the commit of {rows} rows: the server {has}", started.elapsed().as_secs_f64());
                told = Instant::now();
            }
            std::thread::sleep(POLL);
        }
    }
    // And for the server's merges to have left the table at rest. Not
    // where the commit was not seen, which leaves nothing to count from,
    // and not where no row was taken, which leaves nothing to merge.
    let wait_merged = args.wait_merged && rows > 0;
    let settle = (wait_merged && committed_seconds.is_some()).then(|| {
        eprintln!("[{:>5.0}s] committed: waiting for the server's merges to leave the table at rest", started.elapsed().as_secs_f64());
        let settle = settle(|| rt.block_on(look(&target)), started, Duration::try_from_secs_f64(args.wait_merged_secs.max(0.0)).unwrap_or(Duration::MAX));
        if settle.done {
            eprintln!("[{:>5.0}s] the table is at rest: {} merges ended since the commit", started.elapsed().as_secs_f64(), settle.merges.unwrap_or(0));
        }
        settle
    });
    let settled = settle.as_ref().is_some_and(|settle| settle.done);
    let merged = settle.as_ref().and_then(|settle| settle.merged.as_ref());
    let rest = settle.as_ref().filter(|settle| settle.done).and_then(|settle| settle.rest.as_ref());
    let _ = progress.join();

    latencies.sort_unstable();
    let cpu_after = cpu_seconds();
    let server_cpu = match (&before, &after) {
        (Some(a), Some(b)) => Some((b.cpu_user_s + b.cpu_sys_s) - (a.cpu_user_s + a.cpu_sys_s)),
        _ => None,
    };
    let delta = |f: fn(&Snapshot) -> u64| match (&before, &after) {
        (Some(a), Some(b)) => Some(f(b).saturating_sub(f(a))),
        _ => None,
    };
    let total_seconds = committed_seconds.unwrap_or(send_seconds);
    // The merges' figures are of the last look at the server: with
    // --wait-merged, of the table at rest.
    let last = settle.as_ref().and_then(|settle| settle.last.as_ref()).or(after.as_ref());
    let cpu_until = |until: Option<&(f64, Snapshot)>| match (&before, until) {
        (Some(a), Some((_, b))) => Some((b.cpu_user_s + b.cpu_sys_s) - (a.cpu_user_s + a.cpu_sys_s)),
        _ => None,
    };
    let (refused, unanswered, lost) = (counters.refused.load(Relaxed), counters.unanswered.load(Relaxed), counters.lost.load(Relaxed));
    let given_up = counters.given_up.load(Relaxed);
    let merges = |f: fn(&Snapshot) -> u64| match (&before, last) {
        (Some(a), Some(b)) => Some(f(b).saturating_sub(f(a))),
        _ => None,
    };
    let seconds = |ns: Option<u64>| ns.map(|ns| ns as f64 / 1e9);
    let result = LoadResult {
        label: args.label.clone(),
        version: crate::version::version(),
        server_config: args.server_config.clone(),
        mode,
        protocol: if args.grpc { "grpc" } else { "http" },
        form: form.name(),
        encoding: format!("{encoding:?}").to_lowercase(),
        connections: args.connections,
        paced_rows_per_s: args.rows_per_second.filter(|rate| *rate > 0.0),
        rows,
        requests: counters.requests.load(Relaxed),
        otlp_bytes: counters.raw_bytes.load(Relaxed),
        wire_bytes: counters.wire_bytes.load(Relaxed),
        errors: counters.errors.load(Relaxed),
        retries: counters.retries.load(Relaxed),
        send_again: send_agains.kinds(),
        reconnects: counters.reconnects.load(Relaxed),
        resent: counters.resent.load(Relaxed),
        timed_out: counters.timed_out.load(Relaxed),
        unanswered,
        given_up,
        refused,
        refusals: refusals.kinds(),
        all_refused: all_refused.load(Relaxed),
        lost_connections: lost,
        send_seconds,
        rows_per_s: rows as f64 / send_seconds,
        otlp_mb_per_s: counters.raw_bytes.load(Relaxed) as f64 / 1e6 / send_seconds,
        committed_seconds,
        committed_rows_per_s: committed_seconds.map(|s| rows as f64 / s),
        committed: wait_committed.then_some(committed_seconds.is_some()),
        merged_seconds: merged.map(|(at, _)| *at),
        merged_rows_per_s: merged.map(|(at, _)| rows as f64 / at),
        settled: wait_merged.then_some(settled),
        settled_seconds: rest.map(|(at, _)| *at),
        settled_rows_per_s: rest.map(|(at, _)| rows as f64 / at),
        settle_wait_seconds: settle.as_ref().map(|settle| settle.waited),
        merges_while_waiting: settle.as_ref().and_then(|settle| settle.merges),
        latency_ms_p50: percentile(&latencies, 0.50),
        latency_ms_p90: percentile(&latencies, 0.90),
        latency_ms_p99: percentile(&latencies, 0.99),
        latency_ms_max: percentile(&latencies, 1.0),
        client_cpu_s: (cpu_after.0 + cpu_after.1) - (cpu_before.0 + cpu_before.1),
        server_cpu_s: server_cpu,
        server_cpu_cores_avg: server_cpu.map(|c| c / total_seconds),
        server_cpu_cores_sending: match (&before, &at_send_end) {
            (Some(a), Some(b)) => Some(((b.cpu_user_s + b.cpu_sys_s) - (a.cpu_user_s + a.cpu_sys_s)) / send_seconds),
            _ => None,
        },
        server_parquet_bytes: delta(|s| s.parquet_bytes),
        server_files: delta(|s| s.files_uploaded),
        server_commits: delta(|s| s.commits),
        server_commit_conflicts: delta(|s| s.commit_conflicts),
        server_commit_pace_max_ms: last.map(|s| s.commit_pace_max_ms),
        server_commit_seconds: delta(|s| s.commit_ns).map(|ns| ns as f64 / 1e9),
        server_aggregate_seconds: delta(|s| s.aggregate_ns).map(|ns| ns as f64 / 1e9),
        server_aggregate_bytes: delta(|s| s.aggregate_bytes),
        server_index_files: delta(|s| s.index_files_committed),
        server_statistics_seconds: delta(|s| s.statistics_ns).map(|ns| ns as f64 / 1e9),
        server_statistics_bytes: delta(|s| s.statistics_bytes),
        server_metadata_bytes: delta(|s| s.metadata_bytes),
        server_file_list_seconds: delta(|s| s.file_list_ns).map(|ns| ns as f64 / 1e9),
        server_file_list_bytes: delta(|s| s.file_list_bytes),
        server_rss_gb: after.as_ref().map(|s| s.rss_bytes as f64 / 1e9),
        server_cpu_s_merged: cpu_until(merged),
        server_cpu_s_settled: cpu_until(rest),
        server_merges: merges(|s| s.merges),
        server_merge_commits: merges(|s| s.merge_commits),
        server_merged_files: merges(|s| s.merged_files),
        server_merge_source_files: merges(|s| s.merge_source_files),
        server_merge_from_memory: merges(|s| s.merge_from_memory),
        server_rows_merged: merges(|s| s.rows_merged),
        server_merge_bytes: merges(|s| s.merge_bytes),
        server_merge_failures: merges(|s| s.merge_failures),
        server_old_merges: merges(|s| s.old_merges),
        server_old_rows_merged: merges(|s| s.old_rows_merged),
        server_merge_fetch_seconds: seconds(merges(|s| s.merge_fetch_ns)),
        server_merge_splice_seconds: seconds(merges(|s| s.merge_splice_ns)),
        server_merge_again_rows: merges(|s| s.merge_again_rows),
        server_merge_index_seconds: seconds(merges(|s| s.merge_index_ns)),
        server_merge_store_seconds: seconds(merges(|s| s.merge_store_ns)),
        server_merge_commit_seconds: seconds(merges(|s| s.merge_commit_ns)),
        server_expire_commits: merges(|s| s.expire_commits),
        server_upkeep_runs: merges(|s| s.upkeep_runs),
        server_upkeep_versions: merges(|s| s.upkeep_versions),
        server_upkeep_objects: merges(|s| s.upkeep_objects),
        server_upkeep_bytes: merges(|s| s.upkeep_bytes),
        server_upkeep_orphans: merges(|s| s.upkeep_orphans),
        server_upkeep_failures: merges(|s| s.upkeep_failures),
        server_upkeep_failed_deletes: merges(|s| s.upkeep_failed_deletes),
        server_upkeep_seconds: seconds(merges(|s| s.upkeep_ns)),
        server_retention_files: merges(|s| s.retention_files),
        server_retention_rows: merges(|s| s.retention_rows),
    };
    append_result(&args.out, &result)?;
    // The record is written whatever happened, and says it. A load that
    // did not go as it was asked to ends as a command that failed.
    let mut failed: Vec<String> = Vec::new();
    if refused > 0 {
        let kinds: Vec<String> = result.refusals.iter().map(|kind| format!("{} of them: {}", kind.requests, kind.said)).collect();
        failed.push(format!("the server refused {refused} requests ({})", kinds.join("; ")));
    }
    if result.all_refused {
        failed.push(format!("it refused {refused_run} one after another and took none between, so the sender stopped"));
    }
    if given_up > 0 {
        let kinds: Vec<String> = result.send_again.iter().map(|kind| format!("{} answers: {}", kind.answers, kind.said)).collect();
        failed.push(format!("{given_up} requests were given up: the server would not take them for longer than --send-again-secs, {} s ({})", args.send_again_secs, kinds.join("; ")));
    }
    if unanswered > given_up {
        failed.push(format!("{} requests were sent and never answered", unanswered - given_up));
    }
    if lost > 0 {
        failed.push(format!("{lost} of the {} connections ended on an error", args.connections));
    }
    failed.extend(not_committed);
    failed.extend(settle.and_then(|settle| settle.why));
    if wait_merged && committed_seconds.is_none() {
        failed.push("the merges were not waited for".to_string());
    }
    if !failed.is_empty() {
        bail!("the load did not go as asked ({rows} rows acknowledged; its record is written and says the same):\n  {}", failed.join("\n  "));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_request_owed_its_answer_is_asked_again_past_the_loads_time_and_not_for_ever() {
        let (stop, mut until, owed_for) = (AtomicBool::new(false), None, Duration::from_millis(40));
        // While the load's time is not up nothing is given up, and no clock is started.
        assert!(!gives_up(&stop, false, &mut until, owed_for));
        assert!(!gives_up(&stop, true, &mut until, owed_for));
        assert!(until.is_none());
        stop.store(true, Relaxed);
        // Once it is: a request that was not sent, or one of a sender that does not send again.
        assert!(gives_up(&stop, false, &mut until, owed_for));
        assert!(until.is_none());
        // One that is owed its answer is asked again, for so long from the first time and no longer.
        assert!(!gives_up(&stop, true, &mut until, owed_for));
        let first = until.expect("the time it is given up at");
        assert!(!gives_up(&stop, true, &mut until, owed_for));
        assert_eq!(until, Some(first));
        std::thread::sleep(Duration::from_millis(60));
        assert!(gives_up(&stop, true, &mut until, owed_for));
    }

    use clap::Parser;
    use hyper::body::Incoming;
    use hyper::Response;

    /// What the server of a test does.
    #[derive(Clone, Copy)]
    struct Plan {
        /// A request of more bytes than this is refused, as one over a
        /// server's limit is.
        limit: usize,
        /// Whether the rows it takes are said to be committed.
        commits: bool,
        /// How long after rows were last taken it begins a merge, which is
        /// what it says in /stats as its wait; and how long that merge
        /// takes, which is for ever with `None`.
        quiet: Duration,
        merge: Option<Duration>,
        /// For how long after its first request it takes none for now, and
        /// answers each as a server does that is to be sent it again.
        sends_again: Duration,
    }

    const TAKES_ALL: Plan = Plan { limit: usize::MAX, commits: true, quiet: Duration::from_millis(600), merge: Some(Duration::from_millis(400)), sends_again: Duration::ZERO };

    /// The rows of each request of a test's payload file.
    const ROWS: u32 = 10;

    struct Fake {
        plan: Plan,
        rows: AtomicU64,
        refused: AtomicU64,
        taken_at: Mutex<Option<Instant>>,
        /// The answers that a request is to be sent again, and when the
        /// first request came.
        told: AtomicU64,
        asked_at: std::sync::OnceLock<Instant>,
    }

    impl Fake {
        /// What a server says in /stats whose only merge is the one it
        /// begins once its table has been quiet for as long as it waits.
        fn stats(&self) -> Snapshot {
            let mut stats = Snapshot { commit_pace_ms: 50, merge_quiet_ms: self.plan.quiet.as_millis() as u64, rejected: self.refused.load(Relaxed), ..Default::default() };
            if self.plan.commits {
                stats.rows_committed = self.rows.load(Relaxed);
            }
            let quiet_for = self.taken_at.lock().unwrap().map(|at| at.elapsed());
            if let Some(quiet_for) = quiet_for.filter(|quiet_for| *quiet_for >= self.plan.quiet) {
                match self.plan.merge {
                    Some(takes) if quiet_for >= self.plan.quiet + takes => stats.merges = 1,
                    _ => stats.merges_in_flight = 1,
                }
            }
            stats
        }

        /// A request is taken or refused as a server takes and refuses,
        /// over HTTP and over gRPC, in the server's own words.
        async fn answer(self: Arc<Self>, req: Request<Incoming>) -> Result<Response<crate::server::RespBody>, std::convert::Infallible> {
            if req.method() == hyper::Method::GET {
                return Ok(Response::new(Full::new(Bytes::from(serde_json::to_vec(&self.stats()).unwrap())).boxed()));
            }
            let grpc = req.headers().get(CONTENT_TYPE).is_some_and(|said| said == "application/grpc");
            let body = req.into_body().collect().await.map(|body| body.to_bytes()).unwrap_or_default();
            if self.asked_at.get_or_init(Instant::now).elapsed() < self.plan.sends_again {
                self.told.fetch_add(1, Relaxed);
                let (status, why) = (StatusCode::TOO_MANY_REQUESTS, "no room for now: send again");
                return Ok(match grpc {
                    true => crate::server::grpc_response(crate::server::grpc_status(status), why),
                    false => crate::server::refused(status, why),
                });
            }
            // A gRPC message has five bytes before it.
            let over = body.len().saturating_sub(if grpc { 5 } else { 0 }) > self.plan.limit;
            if over {
                self.refused.fetch_add(1, Relaxed);
            } else {
                self.rows.fetch_add(u64::from(ROWS), Relaxed);
                *self.taken_at.lock().unwrap() = Some(Instant::now());
            }
            let (status, why) = (StatusCode::PAYLOAD_TOO_LARGE, "request body too large");
            Ok(match (grpc, over) {
                (true, true) => crate::server::grpc_response(crate::server::grpc_status(status), why),
                (true, false) => crate::server::grpc_response(0, ""),
                (false, true) => crate::server::refused(status, why),
                (false, false) => Response::new(Full::new(Bytes::new()).boxed()),
            })
        }
    }

    /// A server of the test, and where it listens.
    fn fake(plan: Plan) -> (String, Arc<Fake>) {
        let fake = Arc::new(Fake { plan, rows: AtomicU64::new(0), refused: AtomicU64::new(0), taken_at: Mutex::new(None), told: AtomicU64::new(0), asked_at: std::sync::OnceLock::new() });
        let (at, told) = std::sync::mpsc::channel();
        let served = fake.clone();
        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            rt.block_on(async move {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                at.send(listener.local_addr().unwrap().to_string()).unwrap();
                while let Ok((stream, _)) = listener.accept().await {
                    let served = served.clone();
                    tokio::spawn(async move {
                        let service = hyper::service::service_fn(move |req| served.clone().answer(req));
                        let _ = hyper_util::server::conn::auto::Builder::new(TokioExecutor::new()).serve_connection(TokioIo::new(stream), service).await;
                    });
                }
            });
        });
        (told.recv().unwrap(), fake)
    }

    #[derive(clap::Parser)]
    struct Line {
        #[command(flatten)]
        args: LoadgenArgs,
    }

    /// The sender run as its command line runs it, over two connections,
    /// with a payload file of requests of these many bytes: how it ended,
    /// its record, and how long it took. One that has not ended in half a
    /// minute has failed.
    fn sent(target: &str, sizes: &[usize], line: &[&str]) -> (Result<()>, serde_json::Value, Duration) {
        let dir = std::env::temp_dir().join(format!("siglake-loadgen-{}", uuid::Uuid::now_v7().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        let (payloads, out) = (dir.join("requests.otlp"), dir.join("record.jsonl"));
        let mut writer = crate::payload_file::PayloadWriter::create(&payloads, Encoding::Identity).unwrap();
        for size in sizes {
            writer.write(&vec![7u8; *size], ROWS, *size as u32).unwrap();
        }
        writer.finish().unwrap();
        let mut words: Vec<String> = ["loadgen", "--connections", "2", "--client-threads", "1", "--target", target].iter().map(|word| word.to_string()).collect();
        words.extend(["--payloads".to_string(), payloads.display().to_string(), "--out".to_string(), out.display().to_string()]);
        words.extend(line.iter().map(|word| word.to_string()));
        let args = Line::parse_from(words).args;
        let (ended, end) = std::sync::mpsc::channel();
        let began = Instant::now();
        std::thread::spawn(move || ended.send(run_loadgen(args)));
        let how = end.recv_timeout(Duration::from_secs(30)).expect("the sender had not ended in half a minute");
        let took = began.elapsed();
        let record = std::fs::read_to_string(&out).ok().and_then(|text| text.lines().last().map(|line| serde_json::from_str(line).unwrap())).unwrap_or_default();
        let _ = std::fs::remove_dir_all(&dir);
        (how, record, took)
    }

    /// A server begins the merges of a table gone quiet some time after its
    /// last commit. A sender that waits for the merges returns after them,
    /// not at the commit, where no merge is under way yet.
    #[test]
    fn the_wait_for_the_merges_outlasts_a_merge_that_begins_after_the_commit() {
        let (target, fake) = fake(TAKES_ALL);
        let (how, record, took) = sent(&target, &[64; 8], &["--wait-committed", "--wait-merged"]);
        how.expect("a load whose table came to rest");
        let (quiet, merge) = (TAKES_ALL.quiet.as_secs_f64(), TAKES_ALL.merge.unwrap().as_secs_f64());
        assert!(took.as_secs_f64() >= quiet + merge, "returned after {took:?}, before the merge had ended");
        assert_eq!((fake.stats().merges, fake.stats().merges_in_flight), (1, 0));
        let seconds = |name: &str| record[name].as_f64().unwrap_or_else(|| panic!("{name} in {record}"));
        assert_eq!((record["rows"].as_u64(), record["committed"].as_bool(), record["settled"].as_bool(), record["merges_while_waiting"].as_u64()), (Some(80), Some(true), Some(true), Some(1)));
        // The table was at rest when the merge was in it, which is the
        // server's wait and the merge after the commit; the sender knew it
        // a little later. What 1.0.0 called merged is the commit.
        assert!(seconds("settled_seconds") >= seconds("committed_seconds") + quiet + merge - 0.2, "{record}");
        assert!(seconds("settle_wait_seconds") >= quiet + merge && seconds("merged_seconds") < seconds("committed_seconds") + quiet, "{record}");
        assert_eq!(record["server_merges"].as_u64(), Some(1));
        // With --wait-merged alone the commit is waited for all the same.
        let (how, record, took) = sent(&target, &[64; 8], &["--wait-merged"]);
        how.expect("a load whose table came to rest");
        assert!(took.as_secs_f64() >= quiet + merge && record["committed_seconds"].is_f64(), "{took:?} {record}");
    }

    /// A wait that runs out says so: in the record, and by how the command
    /// ends.
    #[test]
    fn a_wait_that_runs_out_fails_and_the_record_says_which() {
        // A merge that never ends.
        let (target, _) = fake(Plan { quiet: Duration::from_millis(100), merge: None, ..TAKES_ALL });
        let (how, record, took) = sent(&target, &[64; 8], &["--wait-committed", "--wait-merged", "--wait-merged-secs", "1.5"]);
        let why = format!("{:#}", how.expect_err("a table that did not come to rest"));
        assert!(why.contains("had not left the table at rest 1.5 s after the commit") && why.contains("1 merges under way"), "{why}");
        assert!(took >= Duration::from_millis(1500) && took < Duration::from_secs(10), "{took:?}");
        assert_eq!((record["rows"].as_u64(), record["committed"].as_bool(), record["settled"].as_bool()), (Some(80), Some(true), Some(false)));
        assert!(record["settled_seconds"].is_null() && record["settle_wait_seconds"].as_f64().unwrap() >= 1.5, "{record}");
        // Rows that are never committed.
        let (target, _) = fake(Plan { commits: false, ..TAKES_ALL });
        let (how, record, took) = sent(&target, &[64; 8], &["--wait-committed", "--wait-merged", "--wait-committed-secs", "0.5"]);
        let why = format!("{:#}", how.expect_err("rows that were not committed"));
        assert!(why.contains("were not all committed 0.5 s after the last of them") && why.contains("has committed 0 of them") && why.contains("the merges were not waited for"), "{why}");
        assert!(took < Duration::from_secs(10), "{took:?}");
        assert_eq!((record["rows"].as_u64(), record["committed"].as_bool(), record["settled"].as_bool()), (Some(80), Some(false), Some(false)));
        assert!(record["committed_seconds"].is_null() && record["settle_wait_seconds"].is_null(), "{record}");
    }

    /// A request the server refuses is counted, said with the server's
    /// status and words, and not sent again: over gRPC as over HTTP.
    #[test]
    fn a_request_the_server_refuses_is_counted_and_said_and_not_sent_again() {
        for (how_sent, said) in [(Some("--grpc"), "gRPC status 8 RESOURCE_EXHAUSTED: request body too large"), (None, "413 Payload Too Large: request body too large")] {
            let (target, fake) = fake(Plan { limit: 100, ..TAKES_ALL });
            let line: Vec<&str> = how_sent.into_iter().collect();
            let (how, record, _) = sent(&target, &[50, 300, 300, 50, 300, 300], &line);
            let why = format!("{:#}", how.expect_err("a load with requests refused"));
            assert!(why.contains(&format!("the server refused 4 requests (4 of them: {said})")), "{why}");
            assert_eq!(fake.refused.load(Relaxed), 4, "each refused request is sent once");
            assert_eq!((record["rows"].as_u64(), record["requests"].as_u64(), record["errors"].as_u64(), record["refused"].as_u64()), (Some(20), Some(2), Some(4), Some(4)), "{record}");
            assert_eq!(record["refusals"], serde_json::json!([{"said": said, "requests": 4}]));
            assert!(record.get("all_refused").is_none(), "{record}");
        }
    }

    /// A sender whose every request is refused ends, and does not send for
    /// as long as it was told to.
    #[test]
    fn a_sender_whose_every_request_is_refused_ends() {
        for how_sent in [Some("--grpc"), None] {
            let (target, fake) = fake(Plan { limit: 100, ..TAKES_ALL });
            let line: Vec<&str> = how_sent.into_iter().chain(["--seconds", "20", "--wait-committed", "--wait-merged"]).collect();
            let (how, record, took) = sent(&target, &[300; 8], &line);
            let why = format!("{:#}", how.expect_err("a load of which nothing was taken"));
            assert!(why.contains("it refused 8 one after another and took none between, so the sender stopped"), "{why}");
            assert!(took < Duration::from_secs(10), "{took:?}");
            // Eight in a row, and at the most one more that each connection had on its way.
            assert!((8..=10).contains(&fake.refused.load(Relaxed)), "{} refused", fake.refused.load(Relaxed));
            assert_eq!((record["rows"].as_u64(), record["all_refused"].as_bool(), record["refused"].as_u64() >= Some(8)), (Some(0), Some(true), true), "{record}");
            // Nothing was taken: there are no merges to wait for.
            assert!(record["settled"].is_null() && record["settle_wait_seconds"].is_null() && took < TAKES_ALL.quiet, "{took:?} {record}");
        }
    }

    #[test]
    fn the_kinds_of_refusal_are_said_once_each_and_not_without_end() {
        let refusals = Refusals::default();
        assert!(refusals.count("413 Payload Too Large: request body too large"));
        assert!(!refusals.count("413 Payload Too Large: request body too large"));
        assert!(refusals.count("400 Bad Request: the body is not an export request"));
        for kind in 0..40 {
            refusals.count(&format!("400 Bad Request: wrong at {kind}"));
        }
        let kinds = refusals.kinds();
        assert_eq!((kinds.len(), kinds[0].requests, kinds.last().unwrap().said.as_str(), kinds.iter().map(|kind| kind.requests).sum::<u64>()), (REFUSAL_KINDS + 1, 2, OTHER_REFUSALS, 43));
        // One line, of a length: a body may be a page.
        assert_eq!(refusal("400 Bad Request", " not\n an export  request "), "400 Bad Request: not an export request");
        assert_eq!(refusal("gRPC status 16 UNAUTHENTICATED", ""), "gRPC status 16 UNAUTHENTICATED");
        assert_eq!(refusal("400 Bad Request", &"x".repeat(900)).len(), "400 Bad Request: ".len() + 200);
        assert_eq!(percent_decoded(b"request body too large"), "request body too large");
        assert_eq!(percent_decoded(b"50%25 of it%0Aleft%"), "50% of it\nleft%");
    }

    /// A request the server will not take for now is sent again until it
    /// is taken: nothing is lost, and what the server said is in the record
    /// once, with every such answer counted.
    #[test]
    fn a_request_not_taken_for_now_is_sent_again_until_it_is_taken() {
        for (how_sent, said, wait) in [(None, "429 Too Many Requests: no room for now: send again", Some(1.0)), (Some("--grpc"), "gRPC status 14 UNAVAILABLE: no room for now: send again", None)] {
            let (target, fake) = fake(Plan { sends_again: Duration::from_millis(300), ..TAKES_ALL });
            let line: Vec<&str> = how_sent.into_iter().chain(["--send-again-secs", "20"]).collect();
            let (how, record, _) = sent(&target, &[64; 6], &line);
            how.expect("a load of which everything was taken in the end");
            let told = fake.told.load(Relaxed);
            assert!(told >= 2, "{told} answers that a request be sent again");
            assert_eq!((fake.rows.load(Relaxed), record["rows"].as_u64(), record["requests"].as_u64()), (60, Some(60), Some(6)), "{record}");
            assert_eq!((record["retries"].as_u64(), record["errors"].as_u64(), record["unanswered"].as_u64(), record["given_up"].as_u64()), (Some(told), Some(0), Some(0), Some(0)), "{record}");
            // One kind of answer, which is what is said once.
            let mut kind = serde_json::json!({"said": said, "answers": told});
            if let Some(wait) = wait {
                kind["wait_asked_s"] = serde_json::json!(wait);
            }
            assert_eq!(record["send_again"], serde_json::json!([kind]));
        }
        // The requests a sender has in hand when its load's time is up are
        // sent again until they are taken.
        let (target, fake) = fake(Plan { sends_again: Duration::from_millis(600), ..TAKES_ALL });
        let (how, record, took) = sent(&target, &[64; 6], &["--seconds", "0.2", "--send-again-secs", "20"]);
        how.expect("a load whose last requests were taken after its time");
        assert!(took >= Duration::from_millis(600), "{took:?}");
        assert!(record["rows"].as_u64() >= Some(20) && record["rows"].as_u64() == Some(fake.rows.load(Relaxed)), "{record}");
        assert_eq!((record["unanswered"].as_u64(), record["given_up"].as_u64()), (Some(0), Some(0)), "{record}");
        // A kind is said the first time, and the longest wait asked for is kept.
        let kinds = SendAgains::default();
        assert!(kinds.count("503 Service Unavailable: stopping", Some(Duration::from_secs(1))));
        assert!(!kinds.count("503 Service Unavailable: stopping", Some(Duration::from_secs(7))) && !kinds.count("503 Service Unavailable: stopping", None));
        assert!(kinds.count("429 Too Many Requests: no room", None));
        let kinds = kinds.kinds();
        assert_eq!((kinds[0].answers, kinds[0].wait_asked_s, kinds[1].answers, kinds[1].wait_asked_s), (3, Some(7.0), 1, None));
    }

    /// A request the server never takes is not sent again without end: in
    /// a load without a time, and past the time of one that has it, the
    /// request is given up after --send-again-secs and the load has failed.
    #[test]
    fn a_request_never_taken_is_given_up_and_the_load_fails() {
        for how_sent in [None, Some("--grpc")] {
            let (target, fake) = fake(Plan { sends_again: Duration::MAX, ..TAKES_ALL });
            let line: Vec<&str> = how_sent.into_iter().chain(["--send-again-secs", "0.4"]).collect();
            let (how, record, took) = sent(&target, &[64; 6], &line);
            let why = format!("{:#}", how.expect_err("a load of which nothing was taken"));
            assert!(why.contains("2 requests were given up") && why.contains("--send-again-secs, 0.4 s") && !why.contains("never answered"), "{why}");
            assert!(took >= Duration::from_millis(400) && took < Duration::from_secs(10), "{took:?}");
            // One request of each connection, and none started after them.
            let told = fake.told.load(Relaxed);
            assert_eq!((fake.rows.load(Relaxed), record["rows"].as_u64(), record["retries"].as_u64()), (0, Some(0), Some(told)), "{record}");
            assert_eq!((record["given_up"].as_u64(), record["unanswered"].as_u64(), record["send_again"][0]["answers"].as_u64()), (Some(2), Some(2), Some(told)), "{record}");
        }
        // While a load's time runs no request is given up, however short
        // the limit; when it is up, the ones in hand are.
        let (target, _) = fake(Plan { sends_again: Duration::MAX, ..TAKES_ALL });
        let (how, record, took) = sent(&target, &[64; 6], &["--seconds", "0.8", "--send-again-secs", "0.1"]);
        let why = format!("{:#}", how.expect_err("a load of which nothing was taken"));
        assert!(why.contains("2 requests were given up"), "{why}");
        assert!(took >= Duration::from_millis(800) && took < Duration::from_secs(10), "{took:?}");
        assert_eq!((record["rows"].as_u64(), record["given_up"].as_u64(), record["unanswered"].as_u64()), (Some(0), Some(2), Some(2)), "{record}");
    }

    /// RESOURCE_EXHAUSTED is sent again only where the server says it may
    /// be, and a RetryInfo that names a wait is read for it.
    #[test]
    fn only_a_retry_info_says_that_a_request_may_be_sent_again() {
        // A google.rpc.Status with one detail: a RetryInfo, and a QuotaFailure.
        assert_eq!(retry_info(b"CAgSBGZ1bGwaLgoodHlwZS5nb29nbGVhcGlzLmNvbS9nb29nbGUucnBjLlJldHJ5SW5mbxICCAE="), Some(None));
        assert_eq!(retry_info(b"CAgSBGZ1bGwaLwopdHlwZS5nb29nbGVhcGlzLmNvbS9nb29nbGUucnBjLlF1b3RhRmFpbHVyZRICCAE"), None);
        assert_eq!(retry_info(b""), None);
        // A RetryInfo that asks for three and a half seconds, and one that names no wait.
        assert_eq!(retry_info(b"CAgSBGZ1bGwaNgoodHlwZS5nb29nbGVhcGlzLmNvbS9nb29nbGUucnBjLlJldHJ5SW5mbxIKCggIAxCAyrXuAQ=="), Some(Some(Duration::from_millis(3500))));
        assert_eq!(retry_info(b"CA4SBWxhdGVyGiwKKHR5cGUuZ29vZ2xlYXBpcy5jb20vZ29vZ2xlLnJwYy5SZXRyeUluZm8SAA=="), Some(None));
    }

    /// How long a rest has to last goes by the server's own waits.
    #[test]
    fn a_table_is_at_rest_once_the_servers_own_waits_have_passed() {
        let (secs, margin) = (Duration::from_secs, REST_MARGIN);
        // A server on its defaults, as it says them: thirty seconds quiet, a look every five.
        assert_eq!(holds(Some(30_000), 5000, false), (secs(40) + margin, secs(10) + margin));
        // One that does not say its quiet wait is taken to have the default, and one that says zero has none.
        assert_eq!(holds(None, 0, false), (secs(40) + margin, secs(10) + margin));
        assert_eq!(holds(Some(0), 5000, false), (secs(10) + margin, secs(10) + margin));
        assert_eq!(holds(Some(120_000), 1000, false).0, secs(122) + margin);
        // After a merge that failed, as long as the server may wait before it begins another.
        assert_eq!(holds(Some(30_000), 5000, true).1, secs(10) + margin + secs(30));
        // And what says that merges are owed.
        let owed = |change: fn(&mut Snapshot)| {
            let mut stats = Snapshot::default();
            change(&mut stats);
            Merges::of(&stats).owed()
        };
        assert!(!owed(|_| ()) && !owed(|stats| stats.merges = 3));
        assert!(owed(|stats| stats.merges_in_flight = 1) && owed(|stats| stats.old_merges_in_flight = 1) && owed(|stats| stats.old_rows_waiting = 1) && owed(|stats| stats.merge_rows_under_way = 1));
        // A merge that failed and waits to be made again is one the server has to do.
        assert!(owed(|stats| stats.merges_waiting_after_failure = 1));
    }
}
