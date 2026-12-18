//! `siglake loadgen`: send OTLP log requests as fast as the server takes them.
//!
//! Requests come from a payload file (replayed from memory) or from the source
//! Parquet file (converted on the fly by a pool of converter threads, the way
//! the Hippodrome loaders work through the file row group by row group).
//! Each connection sends one request at a time and waits for its
//! acknowledgement.

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{anyhow, bail, Context, Result};
use bytes::{BufMut, Bytes, BytesMut};
use clap::Args;
use http_body_util::{BodyExt, Empty, Full};
use hyper::header::{CONTENT_ENCODING, CONTENT_TYPE, HOST};
use hyper::{Request, StatusCode};
use hyper_util::rt::{TokioExecutor, TokioIo};
use serde::Serialize;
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
    /// Move the times of every request to now before it is sent
    /// ([`crate::retime`]): its latest time becomes the moment of sending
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
    /// committed, and report that time too.
    #[arg(long)]
    pub wait_committed: bool,
    /// Then wait until the server has no merge planned or running, and
    /// report that time too. For a server started with --merge.
    #[arg(long)]
    pub wait_merged: bool,
    /// Send a request that failed on the way again, on a new connection,
    /// until it is accepted: what a collector does with a request that was
    /// not acknowledged. For a server that is stopped and started under
    /// the load. A request that was sent and is owed its answer when the
    /// load's time is up is sent again all the same until the answer
    /// comes, for a minute more at the most: no new request is started
    /// then, and what was given up is counted (`unanswered`).
    #[arg(long)]
    pub retry_failed: bool,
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
}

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
    retries: u64,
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
    /// sender goes on asking.
    unanswered: u64,
    /// First request sent to last acknowledgement received.
    send_seconds: f64,
    rows_per_s: f64,
    otlp_mb_per_s: f64,
    /// First request sent to every acknowledged row committed.
    committed_seconds: Option<f64>,
    committed_rows_per_s: Option<f64>,
    /// First request sent to the last merge those commits made due put in
    /// the table.
    merged_seconds: Option<f64>,
    merged_rows_per_s: Option<f64>,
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
    /// Server CPU from the first request to the last merge in the table.
    server_cpu_s_merged: Option<f64>,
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
    Busy,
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
            let status = resp.status();
            let body = resp.into_body().collect().await?.to_bytes();
            Ok(match status {
                StatusCode::OK => Outcome::Accepted,
                StatusCode::TOO_MANY_REQUESTS | StatusCode::SERVICE_UNAVAILABLE => Outcome::Busy,
                other => Outcome::Refused(format!("{other}: {}", String::from_utf8_lossy(&body))),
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
            let headers = resp.headers().clone();
            let collected = resp.into_body().collect().await?;
            let status = collected
                .trailers()
                .and_then(|t| t.get("grpc-status"))
                .or_else(|| headers.get("grpc-status"))
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned);
            Ok(match status.as_deref() {
                Some("0") => Outcome::Accepted,
                Some("14") | Some("8") => Outcome::Busy,
                other => Outcome::Refused(format!("grpc-status {other:?}")),
            })
        }
    }
}

async fn fetch_stats(target: &str) -> Result<Snapshot> {
    let stream = TcpStream::connect(target).await?;
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream)).await?;
    tokio::spawn(conn);
    let req = Request::get("/stats").header(HOST, target).body(Empty::<Bytes>::new())?;
    let resp = sender.send_request(req).await?;
    let body = resp.into_body().collect().await?.to_bytes();
    Ok(serde_json::from_slice(&body)?)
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
    let before = rt.block_on(fetch_stats(&target)).ok();
    let cpu_before = cpu_seconds();
    let started = Instant::now();

    // Progress line once a second.
    let progress_stop = Arc::new(AtomicBool::new(false));
    let progress = {
        let (counters, progress_stop) = (counters.clone(), progress_stop.clone());
        std::thread::spawn(move || {
            let (mut last_rows, mut last_bytes, mut last) = (0u64, 0u64, Instant::now());
            while !progress_stop.load(Relaxed) {
                std::thread::sleep(Duration::from_secs(1));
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
    let mut latencies: Vec<u32> = rt.block_on(async {
        let mut tasks = Vec::new();
        for n in 0..args.connections {
            let (rx, counters, target, stop, names) = (rx.clone(), counters.clone(), target.clone(), stop.clone(), names.clone());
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
                                break;
                            }
                            Ok(Outcome::Busy) => {
                                counters.retries.fetch_add(1, Relaxed);
                                attempt += 1;
                                tokio::time::sleep(Duration::from_millis(20 * u64::from(attempt.min(50)))).await;
                            }
                            Ok(Outcome::Refused(why)) => {
                                if counters.errors.fetch_add(1, Relaxed) == 0 {
                                    eprintln!("request refused: {why}");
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
                Ok(Err(err)) => eprintln!("connection ended: {err:#}"),
                Err(err) => eprintln!("connection task failed: {err}"),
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
    let rows = counters.rows.load(Relaxed);

    // Wait for the table to hold everything that was acknowledged.
    let mut committed_seconds = None;
    let mut after = None;
    if let Some(before) = &before {
        let target_rows = before.rows_committed + rows;
        let deadline = Instant::now() + Duration::from_secs(600);
        loop {
            let snap = rt.block_on(fetch_stats(&target)).ok();
            let done = snap.as_ref().is_some_and(|s| s.rows_committed >= target_rows);
            after = snap.or(after);
            if !args.wait_committed {
                break;
            }
            if done {
                committed_seconds = Some(started.elapsed().as_secs_f64());
                break;
            }
            if Instant::now() > deadline {
                eprintln!("gave up waiting for {target_rows} committed rows");
                break;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    }
    // And for the merges those commits made due.
    let mut merged_seconds = None;
    let mut settled: Option<Snapshot> = None;
    if args.wait_merged && committed_seconds.is_some() {
        let deadline = Instant::now() + Duration::from_secs(900);
        loop {
            let snap = rt.block_on(fetch_stats(&target)).ok();
            let done = snap.as_ref().is_some_and(|s| s.merges_in_flight == 0);
            settled = snap.or(settled);
            if done {
                merged_seconds = Some(started.elapsed().as_secs_f64());
                break;
            }
            if Instant::now() > deadline {
                eprintln!("gave up waiting for the merges to end");
                break;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    }
    progress_stop.store(true, Relaxed);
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
    // The merges' figures are of the last look at the server.
    let last = settled.as_ref().or(after.as_ref());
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
        reconnects: counters.reconnects.load(Relaxed),
        resent: counters.resent.load(Relaxed),
        timed_out: counters.timed_out.load(Relaxed),
        unanswered: counters.unanswered.load(Relaxed),
        send_seconds,
        rows_per_s: rows as f64 / send_seconds,
        otlp_mb_per_s: counters.raw_bytes.load(Relaxed) as f64 / 1e6 / send_seconds,
        committed_seconds,
        committed_rows_per_s: committed_seconds.map(|s| rows as f64 / s),
        merged_seconds,
        merged_rows_per_s: merged_seconds.map(|s| rows as f64 / s),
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
        server_cpu_s_merged: match (&before, &settled) {
            (Some(a), Some(b)) => Some((b.cpu_user_s + b.cpu_sys_s) - (a.cpu_user_s + a.cpu_sys_s)),
            _ => None,
        },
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
    append_result(&args.out, &result)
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
}
