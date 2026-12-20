//! The Model Context Protocol, answered by the reader itself over HTTP:
//! `POST /mcp` at the reader's own address, with the reader's own token.
//!
//! What a model is told here is what `siglake mcp` tells it on standard
//! input and output, by the same code: the tools, their schemas, the text
//! of an answer and its numbers are the client's
//! ([`siglake_client::mcp::Server`]). That code asks a reader over HTTP.
//! Here the reader it asks is this one, and the request it would have sent
//! over a wire is given to [`super::handle`] in its place
//! ([`siglake_client::http::Client::within`]), with the `Authorization`
//! header its caller sent and nothing else that says who asks. So a call
//! of a tool is, to the reader, the request to `/api/v1/sql`,
//! `/api/v1/explain` or `/api/v1/tables` that it would have been from
//! outside: the token and its workspaces, the places, the time, the rows
//! and every refusal are that path's own, and there is no second copy of
//! its rules to drift from it.
//!
//! This module is the transport and no more: which requests are taken at
//! the door, the headers a revision of the protocol has a server check,
//! the status each answer is sent with, and how many answers may be on
//! their way at once. Nothing is kept between requests, and nothing is
//! streamed: an answer is one JSON object.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Frame;
use hyper::header::{HeaderMap, HeaderValue};
use hyper::{Method, Request, Response, StatusCode};
use serde_json::{json, Value};
use siglake::tokens::Right;
use siglake_client::http::{Client, Fault, Handed, Takes};
use siglake_client::mcp::{batch_as_written, id_as_written, supported, Limits, Server, LEGACY, MODERN, VERSION_KEY};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use super::{body_within, denied, discard, handle, task_ended, unanswered, Body, Closing, Cut, Endpoint};

/// The path the protocol is asked at.
pub const PATH: &str = "/mcp";

/// What a message may be longer than a question may: the protocol's own
/// words around the SQL of a call.
const ENVELOPE: usize = 16 << 10;

/// The most messages of one batch, which revision 2025-03-26 has a server
/// receive. They are answered one after another.
pub const MOST_BATCH: usize = 8;

/// The revision whose requests may come several together.
const BATCHES: &str = "2025-03-26";

/// The bytes of an answer given to the connection at a time. An answer is
/// handed over in pieces so that what its asker has not taken stays here,
/// with the way out it holds ([`OnItsWay`]), and not in the connection's
/// own buffers, which hold what they are given.
const PIECE: usize = 64 << 10;

/// What a failure of the kind `token` is told to do, here.
const TOKEN_HINT: &str = "the token is the one this server's host sends with each request (Authorization: Bearer), set where the host was given this server, not in a call";

/// What a question is told when as many are answered as may be at once: the
/// words `/api/v1/sql` says it in. An answer that finds no way out is told
/// the same, in the same reply, so that the code that reads it treats it as
/// it treats the other. A test holds the two to the same bytes.
const BUSY: &str = "as many questions are being answered as may be at once: ask again";

/// What a token that may ask of no workspace is told, as `/api/v1/sql` says
/// it. A test holds the two to the same bytes.
const NOT_FOR_ASKING: &str = "the token is not for asking: it may ask of no workspace";

/// Header mismatch, as revision 2026-07-28 numbers it: a header the
/// revision requires is missing, or says what the body does not.
const HEADER_MISMATCH: i64 = -32020;
/// A protocol version that is not served, as revision 2026-07-28 numbers it.
const UNSUPPORTED_VERSION: i64 = -32022;
const INVALID_REQUEST: i64 = -32600;
const METHOD_NOT_FOUND: i64 = -32601;
const PARSE_ERROR: i64 = -32700;

/// What the reader was told about answering the protocol.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Settings {
    /// Whether the protocol is answered at all. Where it is not, [`PATH`]
    /// is no path of the reader's.
    pub served: bool,
    /// The origins a request may bear (`--mcp-origin`). A request that
    /// bears none is taken: an agent's client sends none, and a browser
    /// sends one with every request a page makes of another address.
    pub origins: Vec<String>,
    /// What a call takes unless it says, and the most it may say.
    pub limits: Limits,
    /// How often a tool's question is asked again when the reader says to
    /// (it is busy, or its catalog or its store is away), as `siglake mcp`
    /// asks again unless told otherwise.
    pub asked_again: u32,
}

impl Default for Settings {
    fn default() -> Settings {
        Settings { served: true, origins: Vec::new(), limits: Limits::default(), asked_again: 2 }
    }
}

impl Settings {
    /// What the reader's own words come to: whether the protocol is
    /// answered, the origins named, the most rows and bytes of a call's
    /// answer, and how long the reader lets a question run. What a call
    /// takes unless it says is what it takes of `siglake mcp` told nothing,
    /// and no more than the most. The most seconds a call may ask for is
    /// the reader's own, a part of a second counted as one; where the
    /// reader has none, what `siglake mcp` gives told nothing.
    pub fn of(served: bool, origins: Vec<String>, most_rows: u64, most_bytes: u64, time: Option<Duration>) -> Settings {
        let unless_told = Limits::default();
        let most_bytes = most_bytes.max(1);
        let most_seconds = time.map_or(unless_told.most_seconds, |time| (time.as_secs_f64().ceil() as u64).max(1));
        let limits = Limits { rows: unless_told.rows.min(most_rows), bytes: unless_told.bytes.min(most_bytes), seconds: unless_told.seconds.min(most_seconds), most_rows, most_bytes, most_seconds };
        // An origin is a scheme, a host and a port, with no path: one
        // written with the slash a browser's address bar shows is the same.
        let origins = origins.into_iter().map(|origin| origin.trim().trim_end_matches('/').to_string()).filter(|origin| !origin.is_empty()).collect();
        Settings { served, origins, limits, asked_again: 2 }
    }
}

const ERAS: [&str; 2] = ["modern", "legacy"];
/// The methods counted by name. Every other is `other`, and a message
/// without an id is `notification` whatever method it names: no line of
/// `/metrics` is named by what a caller sent.
const METHODS: [&str; 10] = ["initialize", "server/discover", "ping", "tools/list", "tools/call", "resources/list", "resources/templates/list", "resources/read", "notification", "other"];
/// How a message that reached the protocol ended: answered; a tool's result
/// that says its call failed; an error of the protocol; taken with nothing
/// to answer.
const OUTCOMES: [&str; 4] = ["ok", "tool_error", "error", "accepted"];
/// Why a request was turned away at the door, before any message of it was
/// answered.
const REFUSED: [&str; 8] = ["method", "origin", "token", "size", "body", "parse", "batch", "header"];

#[derive(Clone, Copy)]
enum Why {
    Method,
    Origin,
    Token,
    Size,
    Body,
    Parse,
    Batch,
    Header,
}

#[derive(Default)]
struct Counts {
    answered: [[[AtomicU64; OUTCOMES.len()]; METHODS.len()]; ERAS.len()],
    refused: [AtomicU64; REFUSED.len()],
}

impl Counts {
    fn refused(&self, why: Why) {
        self.refused[why as usize].fetch_add(1, Relaxed);
    }

    fn answered(&self, modern: bool, method: usize, outcome: usize) {
        self.answered[usize::from(!modern)][method][outcome].fetch_add(1, Relaxed);
    }
}

/// What the endpoint keeps for the protocol: what it was told, the ways
/// out for answers, and the counts.
#[derive(Default)]
pub struct Desk {
    settings: OnceLock<Settings>,
    /// The ways out for answers, and how many there are in all.
    ways: OnceLock<(Arc<Semaphore>, usize)>,
    counts: Counts,
}

impl Desk {
    /// What the reader was told, said once, before the endpoint is served.
    /// Told nothing, the protocol is answered with what a call takes of
    /// `siglake mcp` unless told.
    pub fn told(&self, settings: Settings) {
        let _ = self.settings.set(settings);
    }

    fn settings(&self) -> &Settings {
        self.settings.get_or_init(Settings::default)
    }

    pub(super) fn served(&self) -> bool {
        self.settings().served
    }

    /// The ways out for answers: as many as questions are answered at once.
    /// An answer is made, and held whole, by a call that has no place any
    /// more: its question has ended. Without a bound of their own, answers
    /// that their askers take slowly, or not at all, would be held in any
    /// number. Where the reader was told of no most of questions, four a
    /// processor, as it takes told nothing.
    fn ways(&self, endpoint: &Endpoint) -> &(Arc<Semaphore>, usize) {
        self.ways.get_or_init(|| {
            let most = endpoint.limits.at_once.unwrap_or_else(|| crate::held::AT_ONCE_A_THREAD * std::thread::available_parallelism().map_or(1, |n| n.get()) as u64);
            let most = usize::try_from(most).unwrap_or(usize::MAX).clamp(1, Semaphore::MAX_PERMITS);
            (Arc::new(Semaphore::new(most)), most)
        })
    }

    /// The lines of `/metrics` about the protocol: every name in them is
    /// one of this module's own, and none is of a workspace, a table or an
    /// asker, so they are said in an open scrape.
    pub(super) fn counted(&self, endpoint: &Endpoint) -> String {
        use std::fmt::Write;
        let mut text = String::new();
        if !self.served() {
            return text;
        }
        for (era, methods) in ERAS.iter().zip(&self.counts.answered) {
            for (method, outcomes) in METHODS.iter().zip(methods) {
                for (outcome, count) in OUTCOMES.iter().zip(outcomes) {
                    let count = count.load(Relaxed);
                    if count > 0 {
                        let _ = writeln!(text, "siglake_query_mcp_requests{{era=\"{era}\",method=\"{method}\",outcome=\"{outcome}\"}} {count}");
                    }
                }
            }
        }
        for (why, count) in REFUSED.iter().zip(&self.counts.refused) {
            let _ = writeln!(text, "siglake_query_mcp_refused{{why=\"{why}\"}} {}", count.load(Relaxed));
        }
        let (ways, most) = self.ways(endpoint);
        let _ = writeln!(text, "siglake_query_mcp_answers_on_their_way {}", most.saturating_sub(ways.available_permits()));
        let _ = writeln!(text, "siglake_query_mcp_answers_on_their_way_limit {most}");
        text
    }
}

/// The ways out that one request's answers hold: one for each of its
/// messages whose tool asked the reader, taken when the tool first asks and
/// kept until the answer has been sent, or its asker has gone.
#[derive(Clone, Default)]
struct Ways(Arc<Mutex<Held>>);

#[derive(Default)]
struct Held {
    ways: Vec<OwnedSemaphorePermit>,
    /// The message being answered has one already.
    this: bool,
}

impl Ways {
    fn held(&self) -> std::sync::MutexGuard<'_, Held> {
        self.0.lock().unwrap_or_else(|held| held.into_inner())
    }

    /// A way out for the answer of the message being answered: the one it
    /// has, or one taken now. False when every way is taken.
    fn taken(&self, endpoint: &Endpoint) -> bool {
        let mut held = self.held();
        if !held.this {
            let Ok(way) = endpoint.mcp.ways(endpoint).0.clone().try_acquire_owned() else { return false };
            held.ways.push(way);
            held.this = true;
        }
        true
    }

    /// The next message of the request is answered from here on.
    fn next(&self) {
        self.held().this = false;
    }

    fn all(&self) -> Vec<OwnedSemaphorePermit> {
        std::mem::take(&mut self.held().ways)
    }
}

/// What the reader holds of an answer on its way to its asker.
#[derive(Default)]
struct Going {
    /// What has not been handed to the connection.
    rest: Bytes,
    /// The ways out the answer holds, free again when the last of it has
    /// been handed to the connection or the answer is let go of.
    ways: Vec<OwnedSemaphorePermit>,
    /// How many pieces have been handed to the connection.
    handed: u64,
    /// Let go of as untaken, with what was left of it.
    cut: bool,
    /// Counted among its connection's untaken replies.
    untaken: bool,
    /// The reply itself has been let go of.
    ended: bool,
}

fn going(of: &Mutex<Going>) -> std::sync::MutexGuard<'_, Going> {
    of.lock().unwrap_or_else(|held| held.into_inner())
}

/// An answer on its way to its asker. Handed to the connection a piece at
/// a time: the connection asks for the next piece when it has room for
/// one, so what an asker does not take stays here, where it is counted.
///
/// This is asked for a piece when the connection can send one and not
/// otherwise, so an asker that takes nothing is never asked on behalf of,
/// and would hold its way out for as long as its connection stays. That is
/// seen to by a task of its own ([`untaken`]), as a reply sent in parts is
/// watched.
///
/// One piece is handed over in a turn of the connection's task, and the
/// next in its next turn. All of an answer is here at once, and a
/// connection that can send takes all it is given before it gives its
/// thread up: left to, it sent a whole answer in one turn, half a
/// thousandth of a second for one of the most bytes a call may ask, and
/// with many such answers going the threads that take requests looked
/// for requests that had come only between such turns, so that one waited
/// 11 ms to be taken where it waits a fifth of one (measured, 64 askers).
/// A reply sent in parts as its rows are read gives way so by itself.
struct OnItsWay {
    going: Arc<Mutex<Going>>,
    /// The connection the reply is on, where it counts its untaken replies.
    on: Option<Closing>,
    watch: Option<tokio::task::JoinHandle<()>>,
    ended: bool,
    /// A piece has been handed over in this turn.
    gave: bool,
}

impl hyper::body::Body for OnItsWay {
    type Data = Bytes;
    type Error = Cut;

    fn poll_frame(mut self: Pin<&mut Self>, turn: &mut std::task::Context<'_>) -> std::task::Poll<Option<Result<Frame<Bytes>, Cut>>> {
        use std::task::Poll;
        let this = &mut *self;
        if this.ended {
            return Poll::Ready(None);
        }
        let mut going = going(&this.going);
        if going.cut {
            // Let go of as untaken: the reply ends short of the length it
            // said, and its asker, if it is there after all, sees that.
            this.ended = true;
            return Poll::Ready(Some(Err(Cut)));
        }
        if std::mem::take(&mut this.gave) {
            // The next piece in the task's next turn, which it asks for
            // itself: after whatever else waits for the thread.
            turn.waker().wake_by_ref();
            return Poll::Pending;
        }
        let piece = going.rest.len().min(PIECE);
        let piece = going.rest.split_to(piece);
        going.handed += 1;
        if going.rest.is_empty() {
            going.ways.clear();
            this.ended = true;
        } else {
            this.gave = true;
        }
        Poll::Ready(Some(Ok(Frame::data(piece))))
    }

    fn is_end_stream(&self) -> bool {
        self.ended
    }

    fn size_hint(&self) -> hyper::body::SizeHint {
        let going = going(&self.going);
        hyper::body::SizeHint::with_exact(if going.cut { 0 } else { going.rest.len() as u64 })
    }
}

impl Drop for OnItsWay {
    fn drop(&mut self) {
        if let Some(watch) = &self.watch {
            watch.abort();
        }
        let mut going = going(&self.going);
        going.ended = true;
        going.rest = Bytes::new();
        going.ways.clear();
        if let (true, Some(on)) = (std::mem::take(&mut going.untaken), &self.on) {
            on.carries(|carries| carries.untaken -= 1);
        }
    }
}

/// The watch on an answer on its way, a task of its own on the threads
/// that take requests. An answer of which no piece is taken for `within`
/// is let go of with the ways out it holds: its asker takes nothing, and
/// the ways are for askers that do. Its connection is then seen to as one
/// is whose reply in parts is overdue: one of HTTP/1 is closed, and on one
/// of HTTP/2 the reply is counted among the untaken, for which the
/// connection is closed when it carries nothing else or too many of them.
/// An asker that takes a piece in each such time, however slowly, is left
/// to take them all.
async fn untaken(going_of: Arc<Mutex<Going>>, closing: Option<(Closing, bool)>, within: Duration) {
    let mut seen = 0;
    loop {
        tokio::time::sleep(within).await;
        let mut going = going(&going_of);
        if going.ended || going.rest.is_empty() {
            return;
        }
        if going.handed != seen {
            seen = going.handed;
            continue;
        }
        going.cut = true;
        going.rest = Bytes::new();
        going.ways.clear();
        match closing {
            Some((closing, false)) => closing.close(),
            Some((closing, true)) if !going.untaken => {
                going.untaken = true;
                closing.carries(|carries| carries.untaken += 1);
            }
            _ => {}
        }
        return;
    }
}

/// Whom a reply is for: the connection its request came on, whether that
/// may carry other requests as one of HTTP/2 may, and how long an answer
/// may wait for its asker to take a piece of it.
#[derive(Clone)]
struct Asker {
    closing: Option<(Closing, bool)>,
    takes_within: Duration,
}

/// A reply of the protocol: JSON, with the ways out its answers hold. One
/// that holds none is watched by nothing: it is held as any reply sent
/// whole is, and is a refusal's few words or what answers no tool.
fn said(status: StatusCode, body: String, ways: Vec<OwnedSemaphorePermit>, asker: Option<&Asker>) -> Response<Body> {
    let watched = !ways.is_empty();
    let going = Arc::new(Mutex::new(Going { rest: Bytes::from(body), ways, ..Going::default() }));
    let asker = asker.filter(|_| watched);
    let watch = asker.map(|asker| tokio::spawn(untaken(going.clone(), asker.closing.clone(), asker.takes_within)));
    let on = asker.and_then(|asker| asker.closing.as_ref().map(|(closing, _)| closing.clone()));
    Response::builder().status(status).header("content-type", "application/json").body(OnItsWay { going, on, watch, ended: false, gave: false }.boxed_unsync()).expect("a response")
}

/// A reply with nothing to say: a notification was taken.
fn accepted() -> Response<Body> {
    Response::builder().status(StatusCode::ACCEPTED).body(Full::new(Bytes::new()).map_err(|never| match never {}).boxed_unsync()).expect("a response")
}

/// An error of the protocol as JSON-RPC writes one. `id` is the request's
/// as it wrote it, or `null` where no request could be told.
fn error_line(id: &str, code: i64, message: impl Into<String>, data: Option<Value>) -> String {
    let mut error = json!({"code": code, "message": message.into()});
    if let Some(data) = data {
        error["data"] = data;
    }
    format!("{{\"jsonrpc\":\"2.0\",\"id\":{id},\"error\":{error}}}")
}

fn busy() -> Response<Body> {
    let mut response = unanswered(StatusCode::SERVICE_UNAVAILABLE, "busy", BUSY);
    response.headers_mut().insert("retry-after", HeaderValue::from_static("1"));
    response
}

/// Whether a request is one a tool makes of a reader. No other is given to
/// the reader on a tool's behalf, whatever the code that asks comes to ask.
fn a_tools(method: &Method, path: &str) -> bool {
    matches!((method, path), (&Method::POST, "/api/v1/sql") | (&Method::POST, "/api/v1/explain") | (&Method::GET, "/api/v1/tables"))
}

/// What takes the tools' requests in place of a connection to a reader:
/// this reader's own taking of requests. A request is the tools' own, has
/// a way out for its answer, and is then answered as it would be had it
/// come from outside, by what it bears and by nothing else.
///
/// `#[inline]` for where it is compiled, as [`answer`] says.
#[inline]
fn asks_itself(endpoint: Arc<Endpoint>, ways: Ways) -> Takes {
    Arc::new(move |request: Request<Full<Bytes>>| -> Pin<Box<dyn Future<Output = Response<Handed>> + Send>> {
        let (endpoint, ways) = (endpoint.clone(), ways.clone());
        Box::pin(async move {
            let response = if !a_tools(request.method(), request.uri().path()) {
                unanswered(StatusCode::NOT_FOUND, "request", "not found")
            } else if !ways.taken(&endpoint) {
                busy()
            } else {
                match handle(endpoint, request).await {
                    Ok(response) => response,
                    Err(never) => match never {},
                }
            };
            response.map(|body| body.map_err(|cut| Box::new(cut) as Fault).boxed_unsync())
        })
    })
}

/// The standard Base64 alphabet's value of a character.
fn sextet(byte: u8) -> Option<u32> {
    Some(match byte {
        b'A'..=b'Z' => byte - b'A',
        b'a'..=b'z' => byte - b'a' + 26,
        b'0'..=b'9' => byte - b'0' + 52,
        b'+' => 62,
        b'/' => 63,
        _ => return None,
    } as u32)
}

/// The bytes `encoded` is the Base64 of. The specification says Base64 and
/// no more; each of its examples is of the standard alphabet with padding.
/// Decided here, and not the specification's word: the standard alphabet,
/// padded or not, and no other, so the alphabet made for URLs does not
/// decode.
fn unbase64(encoded: &str) -> Option<Vec<u8>> {
    let padded = encoded.len() - encoded.trim_end_matches('=').len();
    let digits = encoded.as_bytes().get(..encoded.len() - padded)?;
    if padded > 2 || digits.len() % 4 == 1 || (padded > 0 && (digits.len() + padded) % 4 != 0) {
        return None;
    }
    let mut bytes = Vec::with_capacity(digits.len() / 4 * 3 + 2);
    for group in digits.chunks(4) {
        let mut bits = 0u32;
        for digit in group {
            bits = bits << 6 | sextet(*digit)?;
        }
        bits <<= 6 * (4 - group.len());
        bytes.extend_from_slice(&bits.to_be_bytes()[1..group.len()]);
    }
    Some(bytes)
}

/// What a header that names something says (`Mcp-Name`): its value as it
/// is, or what it encodes where it is written `=?base64?…?=`, which a
/// client writes for a name that plain ASCII does not carry and for one
/// that looks so written itself. A value of that shape is always decoded,
/// as the specification has it. `None` for a value that says nothing that
/// can be compared: one with a byte that is not printable ASCII, one that
/// does not decode, and one that decodes to what is no UTF-8 (the last two
/// decided here, by the specification's "contains invalid characters").
fn named_by(value: &HeaderValue) -> Option<String> {
    let bytes = value.as_bytes();
    if !bytes.iter().all(|byte| (0x20..=0x7e).contains(byte)) {
        return None;
    }
    let text = std::str::from_utf8(bytes).ok()?;
    match text.strip_prefix("=?base64?").and_then(|rest| rest.strip_suffix("?=")) {
        Some(encoded) => String::from_utf8(unbase64(encoded)?).ok(),
        None => Some(text.to_string()),
    }
}

/// The one value of a header, as text; `Err` where it is sent twice or is
/// no text.
fn one<'a>(headers: &'a HeaderMap, name: &str) -> Result<Option<&'a HeaderValue>, ()> {
    let mut values = headers.get_all(name).iter();
    match (values.next(), values.next()) {
        (None, _) => Ok(None),
        (Some(value), None) => Ok(Some(value)),
        _ => Err(()),
    }
}

/// How a message is to be read, by the request's headers and its own
/// words.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Era {
    /// Revision 2026-07-28: its version in a header and in the message.
    Modern,
    /// The revisions that begin with `initialize`, and whether this one
    /// has messages come several together.
    Legacy { batches: bool },
}

/// A request turned away for what its headers say against its body: the
/// code and the words.
type Mismatch = (i64, String, Option<Value>);

fn mismatch(words: impl Into<String>) -> Mismatch {
    (HEADER_MISMATCH, format!("Header mismatch: {}", words.into()), None)
}

fn unsupported(requested: &str) -> Mismatch {
    (UNSUPPORTED_VERSION, "Unsupported protocol version".into(), Some(json!({"supported": supported(), "requested": requested})))
}

/// The version a message bears in its own words, where it bears one.
fn borne(message: &Value) -> Option<&Value> {
    message.get("params")?.get("_meta")?.get(VERSION_KEY)
}

/// The era the request's `MCP-Protocol-Version` header says, where it says
/// one. Revision 2025-03-26 has no such header, and a request without one
/// is taken for that revision's, as the later ones have a server do.
fn era_said(headers: &HeaderMap) -> Result<Option<Era>, Mismatch> {
    let Ok(version) = one(headers, "mcp-protocol-version") else { return Err(mismatch("MCP-Protocol-Version is sent once")) };
    let Some(version) = version else { return Ok(None) };
    let Some(version) = version.to_str().ok().map(str::trim) else { return Err(mismatch("MCP-Protocol-Version has characters no version has")) };
    if version == MODERN {
        Ok(Some(Era::Modern))
    } else if LEGACY.contains(&version) {
        Ok(Some(Era::Legacy { batches: version == BATCHES }))
    } else {
        Err(unsupported(version))
    }
}

/// Hold one message to the request's headers, and say which era it is of.
///
/// Revision 2026-07-28 has a client say in headers what the message says
/// (its version, its method, and what a call or a read names), and a
/// server refuse a request where the two differ or a required one is
/// missing. A notification's headers the revision leaves undefined but for
/// the version's: one that says a method is held to it, and one that says
/// none is taken.
fn held_to(headers: &HeaderMap, by_header: Option<Era>, message: &Value) -> Result<Era, Mismatch> {
    let borne = borne(message);
    match by_header {
        None => match borne {
            Some(Value::String(version)) if version == MODERN => Err(mismatch(format!("a request of protocol {MODERN} says its version in the MCP-Protocol-Version header too"))),
            Some(Value::String(version)) => Err(unsupported(version)),
            // No version of its own, or one that is no text, which the
            // answer says: a request of the revision that has no header.
            _ => Ok(Era::Legacy { batches: true }),
        },
        Some(era @ Era::Legacy { .. }) => match borne {
            Some(_) => Err(mismatch(format!("MCP-Protocol-Version names a revision that begins with initialize, and the request bears a version in params._meta[\"{VERSION_KEY}\"], as one of {MODERN} does"))),
            None => Ok(era),
        },
        Some(Era::Modern) => {
            let method = message.get("method").and_then(Value::as_str);
            // No request and no notification: what it is told is not
            // about its headers.
            if method.is_none() {
                return Ok(Era::Modern);
            }
            let is_request = message.get("id").is_some_and(|id| !id.is_null());
            // A request says its version in its own words too. A
            // notification that says none is taken (the revision's words
            // are of requests); one that says another is not.
            match borne.map(Value::as_str) {
                Some(Some(MODERN)) => {}
                None if !is_request => {}
                _ => return Err(mismatch(format!("MCP-Protocol-Version says {MODERN}, and params._meta[\"{VERSION_KEY}\"] does not"))),
            }
            let Ok(of_method) = one(headers, "mcp-method") else { return Err(mismatch("Mcp-Method is sent once")) };
            match (of_method, method) {
                (None, Some(_)) if is_request => return Err(mismatch("Mcp-Method is required, and says the request's method")),
                (Some(header), method) if Some(header.as_bytes()) != method.map(str::as_bytes) => return Err(mismatch("Mcp-Method does not say the message's method")),
                _ => {}
            }
            let names = match method {
                Some("tools/call") | Some("prompts/get") => Some("name"),
                Some("resources/read") => Some("uri"),
                _ => None,
            };
            if let (Some(key), true) = (names, is_request) {
                let Ok(of_name) = one(headers, "mcp-name") else { return Err(mismatch("Mcp-Name is sent once")) };
                let Some(of_name) = of_name else { return Err(mismatch(format!("Mcp-Name is required, and says the request's params.{key}"))) };
                let Some(named) = named_by(of_name) else { return Err(mismatch("Mcp-Name has characters it may not, or is written =?base64?...?= and is no Base64 of UTF-8 text")) };
                if message.get("params").and_then(|params| params.get(key)).and_then(Value::as_str) != Some(named.as_str()) {
                    return Err(mismatch(format!("Mcp-Name does not say the request's params.{key}")));
                }
            }
            Ok(Era::Modern)
        }
    }
}

/// Which of [`METHODS`] a message is counted as.
fn counted_as(message: &Value) -> usize {
    let other = METHODS.len() - 1;
    let Some(method) = message.get("method").and_then(Value::as_str) else { return other };
    if !message.get("id").is_some_and(|id| !id.is_null()) {
        return other - 1;
    }
    METHODS[..other - 1].iter().position(|known| *known == method).unwrap_or(other)
}

/// The id of a message as it wrote it, where it is one a request has.
fn id_of<'a>(message: &Value, written: &'a str) -> Option<&'a str> {
    message.get("id").filter(|id| id.is_string() || id.is_number()).and_then(|_| id_as_written(written))
}

/// What one message came to.
enum Came {
    /// An answer, and the status it would be sent with alone.
    Answer(StatusCode, String),
    /// Taken, with nothing to answer.
    Accepted,
}

/// The status an answer is sent with, by the code of the error it is.
///
/// The specification names a status for a few: revision 2026-07-28 has a
/// method the server does not have answered 404, and a version not served
/// or headers that say what the body does not, 400. What is no message at
/// all (Invalid Request) is 400 as well, in every revision: the ones that
/// begin with `initialize` have a server say so of input it cannot accept.
/// Of every other error the specification says nothing, and it is sent 200
/// (decided here): it is the answer to its request, as a tool's failure is
/// the result of its call.
fn status_of(modern: bool, error: Option<i64>) -> StatusCode {
    match error {
        Some(METHOD_NOT_FOUND) if modern => StatusCode::NOT_FOUND,
        Some(UNSUPPORTED_VERSION | HEADER_MISMATCH | INVALID_REQUEST | PARSE_ERROR) => StatusCode::BAD_REQUEST,
        _ => StatusCode::OK,
    }
}

/// Answer one message of a request. `written` is the message as its sender
/// wrote it.
async fn one_message(endpoint: &Endpoint, server: &Server, headers: &HeaderMap, by_header: Option<Era>, message: &Value, written: &str) -> Came {
    let counts = &endpoint.mcp.counts;
    let (method, id) = (counted_as(message), id_of(message, written));
    let modern_in_words = by_header == Some(Era::Modern) || borne(message).is_some();
    let era = match held_to(headers, by_header, message) {
        Ok(era) => era,
        Err((code, words, data)) => {
            counts.answered(modern_in_words, method, 2);
            return Came::Answer(StatusCode::BAD_REQUEST, error_line(id.unwrap_or("null"), code, words, data));
        }
    };
    let modern = era == Era::Modern;
    // Revision 2026-07-28 has a client post requests and notifications
    // and no responses; the revisions before it have it post the answers
    // to what a server asked, and this server asks nothing.
    if modern && message.is_object() && !message.as_object().is_some_and(|message| message.contains_key("method")) {
        counts.answered(true, method, 2);
        return Came::Answer(StatusCode::BAD_REQUEST, error_line("null", INVALID_REQUEST, "Invalid Request: a request or a notification is posted here, and this is neither", None));
    }
    match server.answered(message, id).await {
        None => {
            counts.answered(modern, method, 3);
            Came::Accepted
        }
        Some(answer) => {
            counts.answered(modern, method, if answer.tool_failed { 1 } else { usize::from(answer.error.is_some()) * 2 });
            // The statuses the specification names, and 200 for the rest,
            // of which it says nothing: an error of the protocol is the
            // answer to its request, and a tool's failure is its result.
            Came::Answer(status_of(modern, answer.error), answer.line)
        }
    }
}

/// Answer a request to [`PATH`].
///
/// Its future is named in full: [`super::handle`] awaits it, and it awaits
/// `handle` for what the tools ask, so one of the two must say what it is
/// without the other being looked into.
///
/// `#[inline]`, here and on [`asks_itself`], is for where the two are
/// compiled and not for speed. A future is compiled into the crate that
/// comes to wait for it or to forget what it is, and each of the two
/// forgets what one is: left to be compiled here, in the library, they
/// brought with them a second copy of all that answers a question, beside
/// the one the program has for its connections and its commands, and the
/// program was 3.9 MiB larger than before it answered the protocol, where
/// with the one copy it is 0.6 MiB larger (measured, stripped). Marked so,
/// they are compiled where they are called from, which is where that one
/// copy is.
#[inline]
pub(super) fn answer(endpoint: Arc<Endpoint>, request: Request<Handed>) -> Pin<Box<dyn Future<Output = Response<Body>> + Send>> {
    Box::pin(answered(endpoint, request))
}

async fn answered(endpoint: Arc<Endpoint>, request: Request<Handed>) -> Response<Body> {
    let (settings, counts) = (endpoint.mcp.settings(), &endpoint.mcp.counts);
    // One address that takes POST: nothing is streamed from it, and no
    // session is kept that could be ended at it.
    if request.method() != Method::POST {
        counts.refused(Why::Method);
        let mut response = unanswered(StatusCode::METHOD_NOT_ALLOWED, "request", "the Model Context Protocol is asked here by POST, a message a request: nothing is streamed from this address, and no session is kept at it");
        response.headers_mut().insert("allow", HeaderValue::from_static("POST"));
        return response;
    }
    // A request a browser makes for a page bears the page's origin. Not
    // held against the request's own Host: where a name has been made to
    // lead here, the Host is that name too.
    if request.headers().get_all(hyper::header::ORIGIN).iter().any(|origin| !settings.origins.iter().any(|known| known.as_bytes().eq_ignore_ascii_case(origin.as_bytes()))) {
        counts.refused(Why::Origin);
        return unanswered(StatusCode::FORBIDDEN, "request", "the request bears an Origin, as one a browser makes for a page does, and this reader was told of no such origin (--mcp-origin)");
    }
    // Before the body is read, as a question's is: without a token the
    // file names, nothing of the request is.
    let authorization = request.headers().get(hyper::header::AUTHORIZATION).cloned();
    if let Some(tokens) = &endpoint.tokens {
        match tokens.workspaces(authorization.as_ref().map(HeaderValue::as_bytes), Right::Ask) {
            Err(why) => {
                counts.refused(Why::Token);
                return denied(why);
            }
            Ok(may_ask_of) if may_ask_of.is_empty() => {
                counts.refused(Why::Token);
                return unanswered(StatusCode::FORBIDDEN, "token", NOT_FOR_ASKING);
            }
            Ok(_) => {}
        }
    }
    let most = endpoint.limits.question_bytes.saturating_add(ENVELOPE);
    let too_long = || {
        counts.refused(Why::Size);
        unanswered(StatusCode::PAYLOAD_TOO_LARGE, "size", format!("the body may be {most} bytes at most"))
    };
    let (parts, body) = request.into_parts();
    let headers = parts.headers;
    if headers.get(hyper::header::CONTENT_LENGTH).and_then(|length| length.to_str().ok()?.parse::<u64>().ok()).is_some_and(|said| said > most as u64) {
        if !headers.contains_key(hyper::header::EXPECT) {
            discard(std::pin::pin!(body)).await;
        }
        return too_long();
    }
    let body = match body_within(body, most).await {
        Ok(Some(body)) => body,
        Ok(None) => return too_long(),
        Err(err) => {
            counts.refused(Why::Body);
            return unanswered(StatusCode::BAD_REQUEST, "request", err);
        }
    };
    let asker = Asker { closing: parts.extensions.get::<Closing>().cloned().map(|closing| (closing, parts.version >= hyper::Version::HTTP_2)), takes_within: endpoint.limits.taken };
    // Answered on the threads questions are answered on, as what it asks
    // is, and not on the few a request is taken on: an answer is read as
    // JSON and written as JSON twice over, a few thousandths of a second
    // of a processor for one of the most bytes a call may ask, and that
    // many calls at once would have every other request wait to be taken
    // behind them (measured: one waited 73 ms where it waits a quarter of
    // one beside the same questions asked at the reader's own address).
    // Let go of with the request, as a question's work is.
    match endpoint.begin(messages(endpoint.clone(), headers, authorization, body, asker)).await {
        Ok(response) => response,
        Err(err) => task_ended(err),
    }
}

/// Answer the messages of a request that is through the door: one, or the
/// several that revision 2025-03-26 has come together.
async fn messages(endpoint: Arc<Endpoint>, headers: HeaderMap, authorization: Option<HeaderValue>, body: Bytes, asker: Asker) -> Response<Body> {
    let (settings, counts) = (endpoint.mcp.settings(), &endpoint.mcp.counts);
    let turned_away = |why: Why, code: i64, words: &str| {
        counts.refused(why);
        said(StatusCode::BAD_REQUEST, error_line("null", code, words, None), Vec::new(), None)
    };
    let Some((written, message)) = std::str::from_utf8(&body).ok().map(str::trim).and_then(|text| Some((text, serde_json::from_str::<Value>(text).ok()?))) else {
        return turned_away(Why::Parse, PARSE_ERROR, "Parse error: the body is not a message as JSON");
    };
    let by_header = match era_said(&headers) {
        Ok(by_header) => by_header,
        Err((code, words, data)) => {
            counts.refused(Why::Header);
            return said(StatusCode::BAD_REQUEST, error_line(id_of(&message, written).unwrap_or("null"), code, words, data), Vec::new(), None);
        }
    };
    let ways = Ways::default();
    let client = Client::within(asks_itself(endpoint.clone(), ways.clone()), authorization);
    let server = Server::new(client, settings.limits, settings.asked_again).hinting_of_a_token(TOKEN_HINT);
    let Value::Array(batch) = &message else {
        return match one_message(&endpoint, &server, &headers, by_header, &message, written).await {
            Came::Answer(status, line) => said(status, line, ways.all(), Some(&asker)),
            Came::Accepted => accepted(),
        };
    };
    // Messages several together are of revision 2025-03-26, which has a
    // server receive them, and of no other: a request that names another
    // revision, or one whose messages bear the later revision's version,
    // holds one message.
    if !matches!(by_header, None | Some(Era::Legacy { batches: true })) || batch.iter().any(|message| borne(message).is_some()) {
        return turned_away(Why::Batch, INVALID_REQUEST, "Invalid Request: a request holds one message: messages several together are of protocol 2025-03-26, which names itself in no header");
    }
    if batch.is_empty() {
        return turned_away(Why::Batch, INVALID_REQUEST, "Invalid Request: a batch holds a message");
    }
    if batch.len() > MOST_BATCH {
        return turned_away(Why::Batch, INVALID_REQUEST, &format!("Invalid Request: a batch holds {MOST_BATCH} messages at the most, and this one holds {}", batch.len()));
    }
    // One after another, each answered before the next is begun: a batch
    // has one place among the reader's questions at a time, as its sender
    // would have had by sending them so.
    let as_written = batch_as_written(written);
    let mut answers = Vec::new();
    for (message, written) in batch.iter().zip(as_written) {
        ways.next();
        if let Came::Answer(_, line) = one_message(&endpoint, &server, &headers, by_header, message, written).await {
            answers.push(line);
        }
    }
    if answers.is_empty() {
        return accepted();
    }
    said(StatusCode::OK, format!("[{}]", answers.join(",")), ways.all(), Some(&asker))
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;
    use std::time::Instant;

    use hyper::body::Body as _;
    use siglake::tokens::Tokens;

    use super::super::tests::{endpoint, every_thread_taken, get, over_the_wire, post, sent, served, under_way};
    use super::super::Limits as Readers;
    use super::*;
    use crate::Engine;

    const LONG: &str = "select sum(value % 7) as n from generate_series(1, 1000000000000)";

    /// What a request of revision 2026-07-28 bears in its own words.
    fn meta() -> Value {
        json!({VERSION_KEY: MODERN, "io.modelcontextprotocol/clientCapabilities": {}, "io.modelcontextprotocol/clientInfo": {"name": "a test", "version": "0"}})
    }

    /// A request of revision 2026-07-28 as its client sends it: its words,
    /// and the headers that say some of them again.
    fn modern(method: &str, mut params: Value) -> (hyper::http::request::Builder, String) {
        params["_meta"] = meta();
        let names = match method {
            "tools/call" => params["name"].as_str(),
            "resources/read" => params["uri"].as_str(),
            _ => None,
        };
        let mut request = Request::post(PATH).header("mcp-protocol-version", MODERN).header("mcp-method", method);
        if let Some(names) = names {
            request = request.header("mcp-name", names);
        }
        (request, json!({"jsonrpc": "2.0", "id": 7, "method": method, "params": params}).to_string())
    }

    /// A request of the revisions that begin with `initialize`, once that
    /// is done: its version is in a header and nowhere in its words.
    fn legacy(method: &str, params: Value) -> (hyper::http::request::Builder, String) {
        (Request::post(PATH).header("mcp-protocol-version", "2025-11-25"), json!({"jsonrpc": "2.0", "id": "a", "method": method, "params": params}).to_string())
    }

    fn call(tool: &str, arguments: Value) -> (hyper::http::request::Builder, String) {
        legacy("tools/call", json!({"name": tool, "arguments": arguments}))
    }

    async fn replied(endpoint: &Arc<Endpoint>, (request, body): (hyper::http::request::Builder, String)) -> Response<Body> {
        handle(endpoint.clone(), request.body(Full::new(Bytes::from(body))).unwrap()).await.unwrap()
    }

    async fn whole(response: Response<Body>) -> String {
        String::from_utf8(response.into_body().collect().await.unwrap().to_bytes().to_vec()).unwrap()
    }

    /// The status of a reply and what it says, as JSON where it is JSON.
    async fn asked(endpoint: &Arc<Endpoint>, request: (hyper::http::request::Builder, String)) -> (StatusCode, Value) {
        let response = replied(endpoint, request).await;
        let status = response.status();
        let body = whole(response).await;
        (status, serde_json::from_str(&body).unwrap_or(Value::String(body)))
    }

    /// What a tool's result says in its text, as the JSON it is.
    fn text_of(answer: &Value) -> Value {
        let text = answer["result"]["content"][0]["text"].as_str().unwrap_or_else(|| panic!("no text in {answer}"));
        serde_json::from_str(text).unwrap_or(Value::String(text.to_string()))
    }

    /// A file of tokens: one for every workspace, one that may ask of
    /// `acme`, one that may only send.
    fn tokens(what: &str) -> (Arc<Tokens>, std::path::PathBuf) {
        let path = std::env::temp_dir().join(format!("siglake-query-mcp-{what}-{}.json", std::process::id()));
        std::fs::write(
            &path,
            r#"{"tokens": [
                {"name": "operators", "token": "all of it", "send": ["*"], "ask": ["*"]},
                {"name": "dashboards", "token": "ask-acme", "ask": ["acme"]},
                {"name": "collector", "token": "send-all", "send": ["*"]}
            ]}"#,
        )
        .unwrap();
        (Arc::new(Tokens::open(&path).unwrap()), path)
    }

    fn with(request: hyper::http::request::Builder, token: Option<&str>) -> hyper::http::request::Builder {
        match token {
            Some(token) => request.header("authorization", format!("Bearer {token}")),
            None => request,
        }
    }

    /// A reader of two empty tables of a catalog, each in a workspace of
    /// its own.
    async fn reader_of_two(what: &str, tokens: Option<Arc<Tokens>>, limits: Readers) -> Arc<Endpoint> {
        use crate::kept::tests::{made, scratch};
        let dir = scratch(&format!("mcp-{what}"));
        let catalog = siglake::catalog::Catalog::memory();
        made(Some(&catalog), &dir, "acme.logs", siglake::batch::Shape::Otel).await;
        made(Some(&catalog), &dir, "other.logs", siglake::batch::Shape::Otel).await;
        let engine = Arc::new(Engine::with_catalog(&[], &crate::Options::default(), Some(catalog)).unwrap());
        Endpoint::new(engine, tokens, true, limits)
    }

    /// The number a line of what the reader counts of the protocol says.
    fn counted(endpoint: &Arc<Endpoint>, line: &str) -> Option<u64> {
        endpoint.mcp.counted(endpoint).lines().find_map(|said| said.strip_prefix(line)?.strip_prefix(' ')?.parse().ok())
    }

    #[tokio::test]
    async fn the_address_takes_post_and_nothing_else() {
        let endpoint = endpoint(Readers::default());
        for method in [Method::GET, Method::DELETE, Method::PUT, Method::OPTIONS, Method::HEAD] {
            let response = replied(&endpoint, (Request::builder().method(method.clone()).uri(PATH).header("mcp-protocol-version", "2025-11-25").header("accept", "text/event-stream"), String::new())).await;
            assert_eq!(response.status(), StatusCode::METHOD_NOT_ALLOWED, "{method}");
            assert_eq!(response.headers().get("allow").map(HeaderValue::as_bytes), Some(&b"POST"[..]), "{method}");
            assert!(whole(response).await.contains(r#""kind":"request""#));
        }
        assert_eq!(asked(&endpoint, legacy("tools/list", json!({}))).await.0, StatusCode::OK);
        assert_eq!(counted(&endpoint, "siglake_query_mcp_refused{why=\"method\"}"), Some(5));
    }

    #[tokio::test]
    async fn a_request_that_names_an_origin_the_reader_was_not_told_of_is_refused() {
        let ask = |endpoint: Arc<Endpoint>, origin: Option<&'static str>| async move {
            let (request, body) = legacy("tools/list", json!({}));
            let request = match origin {
                Some(origin) => request.header("origin", origin),
                None => request,
            };
            asked(&endpoint, (request, body)).await
        };
        // Told of none: a request that names none is answered, as an agent's client is, and one that names any is not.
        let told_none = endpoint(Readers::default());
        assert_eq!(ask(told_none.clone(), None).await.0, StatusCode::OK);
        for origin in ["https://evil.example", "http://localhost:7280", "http://127.0.0.1:7280", "null"] {
            let (status, said) = ask(told_none.clone(), Some(origin)).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{origin}: {said}");
            assert!(said["kind"] == "request" && said["error"].as_str().unwrap().contains("--mcp-origin"), "{said}");
        }
        assert_eq!(counted(&told_none, "siglake_query_mcp_refused{why=\"origin\"}"), Some(4));
        // Told of one, as a person writes it: that one, and no other.
        let told = endpoint(Readers::default());
        told.mcp.told(Settings::of(true, vec!["https://App.Example.com/".into()], 10_000, 1 << 20, None));
        assert_eq!(ask(told.clone(), Some("https://app.example.com")).await.0, StatusCode::OK);
        assert_eq!(ask(told.clone(), None).await.0, StatusCode::OK);
        for origin in ["https://app.example.com.evil.example", "http://app.example.com", "https://app.example.com:8443"] {
            assert_eq!(ask(told.clone(), Some(origin)).await.0, StatusCode::FORBIDDEN, "{origin}");
        }
    }

    #[tokio::test]
    async fn a_token_is_asked_for_before_anything_of_the_request_is_read_in_the_words_a_question_is_told() {
        let (tokens, file) = tokens("door");
        let engine = Arc::new(Engine::with_catalog(&[], &crate::Options::default(), None).unwrap());
        let closed = Endpoint::new(engine, Some(tokens), true, Readers::default());
        let too_long = "x".repeat(3 << 20);
        let bodies = [modern("server/discover", json!({})).1, legacy("initialize", json!({"protocolVersion": "2025-11-25", "capabilities": {}, "clientInfo": {"name": "a test", "version": "0"}})).1, "not a message".to_string(), too_long];
        for body in &bodies {
            for (token, status) in [(None, StatusCode::UNAUTHORIZED), (Some("nobodys"), StatusCode::UNAUTHORIZED), (Some("send-all"), StatusCode::FORBIDDEN)] {
                let here = replied(&closed, (with(Request::post(PATH), token), body.clone())).await;
                let there = replied(&closed, (with(Request::post("/api/v1/sql"), token), r#"{"query": "select 1 as one"}"#.to_string())).await;
                assert_eq!((here.status(), there.status()), (status, status), "{token:?}");
                for header in ["www-authenticate", "content-type"] {
                    assert_eq!(here.headers().get(header), there.headers().get(header), "{header} with {token:?}");
                }
                assert_eq!(here.headers().contains_key("www-authenticate"), status == StatusCode::UNAUTHORIZED);
                let (here, there) = (whole(here).await, whole(there).await);
                assert!(here == there && here.contains(r#""kind":"token""#), "{token:?}: {here} and {there}");
            }
        }
        assert_eq!(counted(&closed, "siglake_query_mcp_refused{why=\"token\"}"), Some(12));
        // With a token that may ask, each is told what it is.
        let said: Vec<StatusCode> = futures::future::join_all(bodies.iter().map(|body| asked(&closed, (with(Request::post(PATH), Some("ask-acme")), body.clone())))).await.into_iter().map(|(status, _)| status).collect();
        // The first bears the later revision's version in its words and none in a header.
        assert_eq!(said, [StatusCode::BAD_REQUEST, StatusCode::OK, StatusCode::BAD_REQUEST, StatusCode::PAYLOAD_TOO_LARGE]);
        std::fs::remove_file(&file).unwrap();
    }

    #[tokio::test]
    async fn a_body_longer_than_a_question_may_be_with_the_protocols_words_about_it_is_refused() {
        let endpoint = endpoint(Readers { question_bytes: 1000, ..Readers::default() });
        let most = 1000 + ENVELOPE;
        let padded = |bytes: usize| {
            let (request, body) = legacy("tools/list", json!({}));
            let pad = bytes - body.len();
            (request, format!("{body}{}", " ".repeat(pad)))
        };
        assert_eq!(asked(&endpoint, padded(most)).await.0, StatusCode::OK);
        let (status, said) = asked(&endpoint, padded(most + 1)).await;
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
        assert!(said["kind"] == "size" && said["error"].as_str().unwrap().contains(&most.to_string()), "{said}");
        // One that says its length is refused by that, before any of it is held.
        let (request, body) = padded(200);
        let (status, said) = asked(&endpoint, (request.header("content-length", (most + 1).to_string()), body)).await;
        assert_eq!((status, said["kind"].as_str()), (StatusCode::PAYLOAD_TOO_LARGE, Some("size")));
        assert_eq!(counted(&endpoint, "siglake_query_mcp_refused{why=\"size\"}"), Some(2));
        // A question nearly as long as a question may be is asked in a call, whose message is longer than a question may be.
        let (request, body) = call("query_sql", json!({"sql": format!("select 1 as one {}", " ".repeat(900))}));
        assert!(body.len() > 1000, "{}", body.len());
        let (status, said) = asked(&endpoint, (request, body)).await;
        assert!(status == StatusCode::OK && said["result"]["isError"] == false, "{said}");
        // One longer than that is refused by the reader as the question it is, and the call told so.
        let (status, said) = asked(&endpoint, call("query_sql", json!({"sql": format!("select 1 as one {}", " ".repeat(2000))}))).await;
        assert!(status == StatusCode::OK && said["result"]["isError"] == true && text_of(&said)["kind"] == "size", "{said}");
    }

    #[tokio::test]
    async fn what_is_no_message_is_told_so_with_no_id() {
        let endpoint = endpoint(Readers::default());
        for body in ["", "not a message", "{\"jsonrpc\": \"2.0\", ", "\u{feff}{}"] {
            let (status, said) = asked(&endpoint, (Request::post(PATH), body.to_string())).await;
            assert_eq!((status, said["error"]["code"].as_i64(), &said["id"]), (StatusCode::BAD_REQUEST, Some(PARSE_ERROR), &Value::Null), "{body:?}: {said}");
        }
        assert_eq!(counted(&endpoint, "siglake_query_mcp_refused{why=\"parse\"}"), Some(4));
        // JSON that is no message: Invalid Request, in every revision.
        for body in ["7", "{}", r#"{"jsonrpc": "1.0", "id": 1, "method": "tools/list"}"#, r#"{"jsonrpc": "2.0", "id": null, "method": "tools/list"}"#] {
            let (status, said) = asked(&endpoint, (Request::post(PATH), body.to_string())).await;
            assert_eq!((status, said["error"]["code"].as_i64()), (StatusCode::BAD_REQUEST, Some(INVALID_REQUEST)), "{body}: {said}");
        }
    }

    #[tokio::test]
    async fn the_header_and_the_requests_own_words_say_one_version() {
        let endpoint = endpoint(Readers::default());
        let ask = |header: Option<&'static str>, words: Option<&'static str>| {
            let endpoint = endpoint.clone();
            async move {
                let mut params = json!({});
                if let Some(words) = words {
                    params["_meta"] = meta();
                    params["_meta"][VERSION_KEY] = words.into();
                }
                let mut request = Request::post(PATH).header("mcp-method", "tools/list");
                if let Some(header) = header {
                    request = request.header("mcp-protocol-version", header);
                }
                let (status, said) = asked(&endpoint, (request, json!({"jsonrpc": "2.0", "id": 7, "method": "tools/list", "params": params}).to_string())).await;
                (status, said["error"]["code"].as_i64(), said)
            }
        };
        // Both say the later revision; neither says any, which is the revision that has no such header; a header of each earlier one.
        for (header, words) in [(Some(MODERN), Some(MODERN)), (None, None), (Some("2025-11-25"), None), (Some("2025-06-18"), None), (Some("2025-03-26"), None), (Some("2024-11-05"), None)] {
            let (status, code, said) = ask(header, words).await;
            assert_eq!((status, code), (StatusCode::OK, None), "{header:?} {words:?}: {said}");
            assert_eq!(said["result"].get("resultType").is_some(), header == Some(MODERN), "{said}");
        }
        // One says the later revision and the other does not.
        for (header, words) in [(Some(MODERN), None), (Some(MODERN), Some("2025-11-25")), (Some(MODERN), Some("2030-01-01")), (None, Some(MODERN)), (Some("2025-11-25"), Some(MODERN)), (Some("2025-11-25"), Some("2025-11-25"))] {
            let (status, code, said) = ask(header, words).await;
            assert_eq!((status, code), (StatusCode::BAD_REQUEST, Some(HEADER_MISMATCH)), "{header:?} {words:?}: {said}");
            assert_eq!(said["id"], 7, "{said}");
        }
        // A version that is not served, in the header or in the words alone.
        for (header, words, requested) in [(Some("2030-01-01"), None, "2030-01-01"), (Some("2030-01-01"), Some(MODERN), "2030-01-01"), (None, Some("2030-01-01"), "2030-01-01"), (Some(""), None, "")] {
            let (status, code, said) = ask(header, words).await;
            assert_eq!((status, code), (StatusCode::BAD_REQUEST, Some(UNSUPPORTED_VERSION)), "{header:?} {words:?}: {said}");
            assert_eq!(said["error"]["data"], json!({"supported": ["2026-07-28", "2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05"], "requested": requested}), "{said}");
        }
        // The header said twice says nothing.
        let (request, body) = modern("tools/list", json!({}));
        let (status, said) = asked(&endpoint, (request.header("mcp-protocol-version", "2025-11-25"), body)).await;
        assert_eq!((status, said["error"]["code"].as_i64()), (StatusCode::BAD_REQUEST, Some(HEADER_MISMATCH)), "{said}");
    }

    #[tokio::test]
    async fn a_request_of_the_later_revision_says_its_method_and_what_it_names_in_headers() {
        let endpoint = endpoint(Readers::default());
        let ask = |method: &'static str, params: Value, headers: Vec<(&'static str, &'static str)>| {
            let endpoint = endpoint.clone();
            async move {
                let mut params = params;
                params["_meta"] = meta();
                let mut request = Request::post(PATH).header("mcp-protocol-version", MODERN);
                for (name, value) in headers {
                    request = request.header(name, value);
                }
                let (status, said) = asked(&endpoint, (request, json!({"jsonrpc": "2.0", "id": 7, "method": method, "params": params}).to_string())).await;
                (status, said["error"]["code"].as_i64(), said)
            }
        };
        let mismatch = (StatusCode::BAD_REQUEST, Some(HEADER_MISMATCH));
        let tool = || json!({"name": "explain_query", "arguments": {"sql": "select 1 as one"}});
        let guide = || json!({"uri": siglake_client::mcp::GUIDE_URI});
        // The method.
        assert_eq!(ask("tools/list", json!({}), vec![("mcp-method", "tools/list")]).await.0, StatusCode::OK);
        for headers in [vec![], vec![("mcp-method", "tools/call")], vec![("mcp-method", "Tools/List")], vec![("mcp-method", "tools/list"), ("mcp-method", "tools/list")]] {
            let (status, code, said) = ask("tools/list", json!({}), headers.clone()).await;
            assert_eq!((status, code), mismatch, "{headers:?}: {said}");
        }
        // What a call names, and what a read names: plainly, and written as the revision writes what ASCII does not carry.
        for (method, params, name) in [("tools/call", tool(), "explain_query"), ("tools/call", tool(), "=?base64?ZXhwbGFpbl9xdWVyeQ==?="), ("tools/call", tool(), "=?base64?ZXhwbGFpbl9xdWVyeQ?="), ("resources/read", guide(), "siglake://query-guide"), ("resources/read", guide(), "=?base64?c2lnbGFrZTovL3F1ZXJ5LWd1aWRl?=")] {
            let (status, code, said) = ask(method, params, vec![("mcp-method", method), ("mcp-name", name)]).await;
            assert_eq!((status, code), (StatusCode::OK, None), "{method} {name}: {said}");
        }
        for (method, params, name) in [
            ("tools/call", tool(), None),
            ("tools/call", tool(), Some("query_sql")),
            ("tools/call", tool(), Some("Explain_Query")),
            ("tools/call", tool(), Some("=?base64?cXVlcnlfc3Fs?=")),
            ("tools/call", tool(), Some("=?base64?not base64?=")),
            ("tools/call", tool(), Some("=?base64?ZXhwbGFpbl9xdWVyeQ=?=")),
            ("resources/read", guide(), None),
            ("resources/read", guide(), Some("siglake://another")),
        ] {
            let mut headers = vec![("mcp-method", method)];
            headers.extend(name.map(|name| ("mcp-name", name)));
            let (status, code, said) = ask(method, params, headers).await;
            assert_eq!((status, code), mismatch, "{method} {name:?}: {said}");
            assert!(said["error"]["message"].as_str().unwrap().starts_with("Header mismatch: Mcp-Name"), "{said}");
        }
        // A call's name that is no text is not what any header says.
        assert_eq!(ask("tools/call", json!({"name": 7}), vec![("mcp-method", "tools/call"), ("mcp-name", "7")]).await.1, Some(HEADER_MISMATCH));
        // What names nothing is asked for no such header, and one it was sent besides is not read; nor is a header about a parameter.
        assert_eq!(ask("tools/list", json!({}), vec![("mcp-method", "tools/list"), ("mcp-name", "anything"), ("mcp-param-sql", "=?base64?!!?=")]).await.0, StatusCode::OK);
        // The earlier revisions have none of these, and are held to none.
        let (request, body) = call("explain_query", json!({"sql": "select 1 as one"}));
        assert_eq!(asked(&endpoint, (request.header("mcp-method", "tools/list").header("mcp-name", "query_sql"), body)).await.0, StatusCode::OK);
    }

    #[test]
    fn what_a_header_names_is_read_as_the_revision_writes_it() {
        let named = |value: &[u8]| named_by(&HeaderValue::from_bytes(value).unwrap());
        // The specification's own examples, and its two plain names.
        for (written, says) in [
            ("=?base64?SGVsbG8sIOS4lueVjA==?=", "Hello, 世界"),
            ("=?base64?IHBhZGRlZCA=?=", " padded "),
            ("=?base64?bGluZTEKbGluZTI=?=", "line1\nline2"),
            ("=?base64?PT9iYXNlNjQ/bGl0ZXJhbD89?=", "=?base64?literal?="),
            ("get_weather", "get_weather"),
            ("file:///projects/myapp/config.json", "file:///projects/myapp/config.json"),
            // A resource's address with a character ASCII has not.
            ("=?base64?ZmlsZTovLy9wcm9qZWN0cy9jYWbDqS9tZW51Lmpzb24=?=", "file:///projects/café/menu.json"),
            // Without the padding, which the specification's examples have and its words do not ask for.
            ("=?base64?SGVsbG8sIOS4lueVjA?=", "Hello, 世界"),
            ("=?base64?IHBhZGRlZCA?=", " padded "),
            ("=?base64??=", ""),
            // The markers are as they are written, in small letters: anything else is a plain value.
            ("=?BASE64?IHBhZGRlZCA=?=", "=?BASE64?IHBhZGRlZCA=?="),
            ("=?base64?IHBhZGRlZCA=", "=?base64?IHBhZGRlZCA="),
            ("x=?base64?IHBhZGRlZCA=?=", "x=?base64?IHBhZGRlZCA=?="),
        ] {
            assert_eq!(named(written.as_bytes()).as_deref(), Some(says), "{written}");
        }
        // What is written as encoded and does not decode, the alphabet made for URLs among it; what decodes to no UTF-8; and bytes ASCII has not, bare.
        for written in [&b"=?base64?x?="[..], b"=?base64?SGVsbG8sIOS4lueVjA=?=", b"=?base64?SGVsbG8sIOS4lueVjA===?=", b"=?base64?SGVs bG8=?=", b"=?base64?PT9iYXNlNjQ_bGl0ZXJhbD89?=", b"=?base64?PT9iYXNlNjQ-?=", b"=?base64?/w==?=", b"=?base64?gICA?=", "caf\u{e9}".as_bytes(), b"a\tb"] {
            assert_eq!(named(written), None, "{:?}", String::from_utf8_lossy(written));
        }
        // A plain value of the encoded shape is read as encoded, as the revision has a client encode one: not as the text it is.
        assert_eq!(named(b"=?base64?aGk=?=").as_deref(), Some("hi"));
        assert_eq!(named(b"=?base64?literal?="), None, "what it decodes to is no UTF-8");
    }

    #[tokio::test]
    async fn a_notification_is_taken_and_answered_nothing() {
        let endpoint = endpoint(Readers::default());
        let notify = |method: &'static str, modern: bool, headers: Vec<(&'static str, &'static str)>| {
            let endpoint = endpoint.clone();
            async move {
                let mut request = Request::post(PATH);
                for (name, value) in headers {
                    request = request.header(name, value);
                }
                let mut message = json!({"jsonrpc": "2.0", "method": method, "params": {}});
                if modern {
                    message["params"]["_meta"] = meta();
                }
                let response = replied(&endpoint, (request, message.to_string())).await;
                (response.status(), whole(response).await)
            }
        };
        let taken = (StatusCode::ACCEPTED, String::new());
        // Of the earlier revisions, with the header and without; of the later one, which is asked for no header of its method.
        assert_eq!(notify("notifications/initialized", false, vec![]).await, taken);
        assert_eq!(notify("notifications/initialized", false, vec![("mcp-protocol-version", "2025-06-18")]).await, taken);
        assert_eq!(notify("notifications/cancelled", false, vec![("mcp-protocol-version", "2025-11-25")]).await, taken);
        assert_eq!(notify("notifications/cancelled", true, vec![("mcp-protocol-version", MODERN)]).await, taken);
        assert_eq!(notify("notifications/cancelled", false, vec![("mcp-protocol-version", MODERN)]).await, taken);
        assert_eq!(notify("notifications/cancelled", true, vec![("mcp-protocol-version", MODERN), ("mcp-method", "notifications/cancelled")]).await, taken);
        // One whose header names another method than it is, or whose words name another version, is not.
        let (status, said) = notify("notifications/cancelled", true, vec![("mcp-protocol-version", MODERN), ("mcp-method", "tools/list")]).await;
        assert!(status == StatusCode::BAD_REQUEST && said.contains("-32020"), "{said}");
        assert_eq!(notify("notifications/cancelled", true, vec![]).await.0, StatusCode::BAD_REQUEST);
        // The version is asked of it as of any request of its revision.
        let (status, said) = notify("notifications/cancelled", false, vec![("mcp-protocol-version", "2030-01-01")]).await;
        assert!(status == StatusCode::BAD_REQUEST && said.contains("-32022"), "{said}");
        assert_eq!(counted(&endpoint, "siglake_query_mcp_requests{era=\"legacy\",method=\"notification\",outcome=\"accepted\"}"), Some(3));
        assert_eq!(counted(&endpoint, "siglake_query_mcp_requests{era=\"modern\",method=\"notification\",outcome=\"accepted\"}"), Some(3));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_answer_is_sent_with_the_status_the_specification_names_and_200_where_it_names_none() {
        let endpoint = endpoint(Readers::default());
        // A method the server has not: 404 in the later revision, and the answer to its request before.
        let (status, said) = asked(&endpoint, modern("prompts/list", json!({}))).await;
        assert_eq!((status, said["error"]["code"].as_i64(), &said["id"]), (StatusCode::NOT_FOUND, Some(METHOD_NOT_FOUND), &json!(7)), "{said}");
        let (status, said) = asked(&endpoint, legacy("prompts/list", json!({}))).await;
        assert_eq!((status, said["error"]["code"].as_i64(), &said["id"]), (StatusCode::OK, Some(METHOD_NOT_FOUND), &json!("a")), "{said}");
        // The later revision took ping away.
        assert_eq!(asked(&endpoint, modern("ping", json!({}))).await.0, StatusCode::NOT_FOUND);
        assert_eq!(asked(&endpoint, legacy("ping", json!({}))).await, (StatusCode::OK, json!({"jsonrpc": "2.0", "id": "a", "result": {}})));
        // Every other error of the protocol is the answer to its request, in each revision.
        for request in [modern("tools/call", json!({"name": "no_such_tool", "arguments": {}})), legacy("tools/call", json!({"name": "no_such_tool", "arguments": {}})), legacy("resources/read", json!({"uri": "siglake://another"})), legacy("server/discover", json!({}))] {
            let (status, said) = asked(&endpoint, request).await;
            assert!(status == StatusCode::OK && said["error"]["code"].is_i64() && said.get("result").is_none(), "{said}");
        }
        // A tool's failure is the result of its call.
        for request in [call("query_sql", json!({"sql": "select from where"})), modern("tools/call", json!({"name": "query_sql", "arguments": {"sql": "select from where"}})), call("query_sql", json!({}))] {
            let (status, said) = asked(&endpoint, request).await;
            assert!(status == StatusCode::OK && said["result"]["isError"] == true, "{said}");
        }
        assert_eq!(status_of(true, Some(-32603)), StatusCode::OK);
        assert_eq!(status_of(false, Some(-32602)), StatusCode::OK);
        assert_eq!(status_of(false, None), StatusCode::OK);
    }

    #[tokio::test]
    async fn an_answer_posted_is_refused_by_the_later_revision_and_taken_by_the_earlier() {
        let endpoint = endpoint(Readers::default());
        let answer = r#"{"jsonrpc": "2.0", "id": 1, "result": {}}"#.to_string();
        let (status, said) = asked(&endpoint, (Request::post(PATH).header("mcp-protocol-version", MODERN), answer.clone())).await;
        assert_eq!((status, said["error"]["code"].as_i64(), &said["id"]), (StatusCode::BAD_REQUEST, Some(INVALID_REQUEST), &Value::Null), "{said}");
        for request in [Request::post(PATH).header("mcp-protocol-version", "2025-11-25"), Request::post(PATH)] {
            let response = replied(&endpoint, (request, answer.clone())).await;
            assert_eq!((response.status(), whole(response).await), (StatusCode::ACCEPTED, String::new()));
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn messages_come_several_together_in_the_one_revision_that_has_them() {
        let endpoint = endpoint(Readers::default());
        let message = |id: Value, method: &str, params: Value| match id {
            Value::Null => json!({"jsonrpc": "2.0", "method": method, "params": params}),
            id => json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}),
        };
        let several = json!([
            message(json!(3), "tools/call", json!({"name": "query_sql", "arguments": {"sql": "select 3 as n"}})),
            message(Value::Null, "notifications/initialized", json!({})),
            message(json!("two"), "ping", json!({})),
            message(json!(1), "tools/call", json!({"name": "query_sql", "arguments": {"sql": "select 1 as n"}})),
            message(json!(9), "prompts/list", json!({})),
            json!(7),
        ])
        .to_string();
        // With no header, and with the header of the revision: answered in order, each as it would be alone.
        for request in [Request::post(PATH), Request::post(PATH).header("mcp-protocol-version", "2025-03-26")] {
            let (status, said) = asked(&endpoint, (request, several.clone())).await;
            assert_eq!(status, StatusCode::OK, "{said}");
            let said = said.as_array().unwrap();
            assert_eq!(said.iter().map(|answer| answer["id"].clone()).collect::<Vec<_>>(), [json!(3), json!("two"), json!(1), json!(9), Value::Null], "{said:?}");
            assert_eq!((text_of(&said[0])["rows"][0][0].as_i64(), text_of(&said[2])["rows"][0][0].as_i64()), (Some(3), Some(1)), "{said:?}");
            assert_eq!((said[3]["error"]["code"].as_i64(), said[4]["error"]["code"].as_i64()), (Some(METHOD_NOT_FOUND), Some(INVALID_REQUEST)));
        }
        // Nothing in it that is answered: taken.
        let quiet = json!([message(Value::Null, "notifications/initialized", json!({})), {"jsonrpc": "2.0", "id": 1, "result": {}}]).to_string();
        let response = replied(&endpoint, (Request::post(PATH), quiet)).await;
        assert_eq!((response.status(), whole(response).await), (StatusCode::ACCEPTED, String::new()));
        // Any other revision has one message a request, and so has a batch whose messages bear the later one's version.
        let turned_away = |request: hyper::http::request::Builder, body: String| {
            let endpoint = endpoint.clone();
            async move {
                let (status, said) = asked(&endpoint, (request, body)).await;
                assert_eq!((status, said["error"]["code"].as_i64(), &said["id"]), (StatusCode::BAD_REQUEST, Some(INVALID_REQUEST), &Value::Null), "{said}");
            }
        };
        for version in ["2024-11-05", "2025-06-18", "2025-11-25", MODERN] {
            turned_away(Request::post(PATH).header("mcp-protocol-version", version), several.clone()).await;
        }
        turned_away(Request::post(PATH), format!("[{}]", modern("tools/list", json!({})).1)).await;
        // None, and more than a batch may hold.
        turned_away(Request::post(PATH), "[]".into()).await;
        let pings = |n: usize| Value::Array((0..n).map(|id| message(json!(id), "ping", json!({}))).collect()).to_string();
        turned_away(Request::post(PATH), pings(MOST_BATCH + 1)).await;
        let (status, said) = asked(&endpoint, (Request::post(PATH), pings(MOST_BATCH))).await;
        assert_eq!((status, said.as_array().map(Vec::len)), (StatusCode::OK, Some(MOST_BATCH)));
        assert_eq!(counted(&endpoint, "siglake_query_mcp_refused{why=\"batch\"}"), Some(7));
    }

    #[tokio::test]
    async fn nothing_is_kept_between_requests_and_nothing_is_streamed() {
        let endpoint = endpoint(Readers::default());
        // Asked before any initialize, as the first thing: answered.
        assert_eq!(asked(&endpoint, legacy("tools/list", json!({}))).await.0, StatusCode::OK);
        let (request, body) = legacy("initialize", json!({"protocolVersion": "2025-11-25", "capabilities": {}, "clientInfo": {"name": "a test", "version": "0"}}));
        let response = replied(&endpoint, (request.header("accept", "application/json, text/event-stream"), body)).await;
        assert_eq!(response.status(), StatusCode::OK);
        // No session is begun,
        assert!(!response.headers().contains_key("mcp-session-id"));
        assert_eq!(response.headers().get("content-type").map(HeaderValue::as_bytes), Some(&b"application/json"[..]));
        let said: Value = serde_json::from_str(&whole(response).await).unwrap();
        assert_eq!(said["result"]["protocolVersion"], "2025-11-25");
        // and one that a request names is not looked for.
        let (request, body) = legacy("tools/list", json!({}));
        let response = replied(&endpoint, (request.header("mcp-session-id", "no such session").header("last-event-id", "7").header("accept", "text/event-stream"), body)).await;
        assert_eq!((response.status(), response.headers().get("content-type").map(HeaderValue::as_bytes)), (StatusCode::OK, Some(&b"application/json"[..])));
        // Nothing says where a token is to be had: that is asked of whoever runs the reader.
        for path in ["/.well-known/oauth-protected-resource", "/.well-known/oauth-protected-resource/mcp", "/.well-known/oauth-authorization-server"] {
            assert_eq!(sent(&endpoint, Request::get(path), "").await.0, StatusCode::NOT_FOUND, "{path}");
        }
    }

    #[tokio::test]
    async fn a_reader_told_not_to_answer_the_protocol_has_no_such_address() {
        let endpoint = endpoint(Readers::default());
        endpoint.mcp.told(Settings::of(false, Vec::new(), 10_000, 1 << 20, None));
        let (request, body) = legacy("tools/list", json!({}));
        let here = sent(&endpoint, request, &body).await;
        assert_eq!(here.0, StatusCode::NOT_FOUND);
        assert_eq!(here, sent(&endpoint, Request::post("/no-such-address"), &body).await);
        assert_eq!(sent(&endpoint, Request::get(PATH), "").await.0, StatusCode::NOT_FOUND);
        assert!(!sent(&endpoint, Request::get("/metrics"), "").await.1.contains("mcp"));
    }

    #[test]
    fn the_most_a_call_may_take_is_what_the_reader_was_told() {
        let unless_told = Settings::of(true, Vec::new(), 10_000, 1 << 20, Some(Duration::from_secs(300)));
        assert_eq!(unless_told, Settings::default());
        assert_eq!(unless_told.limits, Limits { rows: 100, bytes: 32_768, seconds: 30, most_rows: 10_000, most_bytes: 1 << 20, most_seconds: 300 });
        // Told less than a call takes unless it says: that is what it takes.
        let less = Settings::of(true, vec![" https://a.example/ ".into(), String::new()], 5, 1024, Some(Duration::from_millis(1500)));
        assert_eq!(less.limits, Limits { rows: 5, bytes: 1024, seconds: 2, most_rows: 5, most_bytes: 1024, most_seconds: 2 });
        assert_eq!(less.origins, ["https://a.example"]);
        // A reader that lets a question run as long as it takes: a call may ask for what `siglake mcp` gives told nothing.
        assert_eq!(Settings::of(true, Vec::new(), 0, 0, None).limits, Limits { rows: 0, bytes: 1, seconds: 30, most_rows: 0, most_bytes: 1, most_seconds: 300 });
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_call_is_held_to_the_most_the_reader_was_told() {
        let endpoint = endpoint(Readers::default());
        endpoint.mcp.told(Settings::of(true, Vec::new(), 5, 1 << 20, Some(Duration::from_secs(2))));
        let (_, tools) = asked(&endpoint, legacy("tools/list", json!({}))).await;
        let query = tools["result"]["tools"].as_array().unwrap().iter().find(|tool| tool["name"] == "query_sql").unwrap();
        let of = |what: &str| (query["inputSchema"]["properties"][what]["default"].as_u64(), query["inputSchema"]["properties"][what]["maximum"].as_u64());
        assert_eq!((of("max_rows"), of("max_bytes"), of("timeout_seconds")), ((Some(5), Some(5)), (Some(32_768), Some(1 << 20)), (Some(2), Some(2))));
        let (_, said) = asked(&endpoint, call("query_sql", json!({"sql": "select value from generate_series(1, 50)", "max_rows": 40}))).await;
        let said = text_of(&said);
        assert_eq!((said["rows"].as_array().map(Vec::len), said["truncated"].as_bool()), (Some(5), Some(true)), "{said}");
        // The seconds: the question is given up when the reader's most is over, however long the call asked for.
        let began = Instant::now();
        let (status, said) = asked(&endpoint, call("query_sql", json!({"sql": LONG, "timeout_seconds": 60}))).await;
        assert!(status == StatusCode::OK && said["result"]["isError"] == true && text_of(&said)["kind"] == "time", "{said}");
        assert!(began.elapsed() < Duration::from_secs(10), "{:?}", began.elapsed());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_reader_is_asked_only_what_a_tool_asks_whoever_asks_it() {
        let endpoint = endpoint(Readers::default());
        let takes = asks_itself(endpoint.clone(), Ways::default());
        let ask = |method: Method, path: &'static str| {
            let asked = takes(Request::builder().method(method).uri(path).body(Full::new(Bytes::from(r#"{"query": "select 1 as one"}"#))).unwrap());
            async move {
                let response = asked.await;
                (response.status(), String::from_utf8(response.into_body().collect().await.unwrap().to_bytes().to_vec()).unwrap())
            }
        };
        for (method, path) in [(Method::GET, "/api/v1/tables"), (Method::POST, "/api/v1/sql"), (Method::POST, "/api/v1/explain")] {
            assert_eq!(ask(method.clone(), path).await.0, StatusCode::OK, "{method} {path}");
        }
        let not_found = sent(&endpoint, Request::get("/no-such-address"), "").await;
        let others = [
            (Method::GET, "/stats"),
            (Method::GET, "/metrics"),
            (Method::GET, "/held"),
            (Method::GET, "/heap"),
            (Method::GET, "/heap/allocator"),
            (Method::GET, "/readyz"),
            (Method::GET, "/api/v1/version"),
            (Method::POST, PATH),
            (Method::GET, "/api/v1/sql"),
            (Method::GET, "/api/v1/explain"),
            (Method::POST, "/api/v1/tables"),
            (Method::DELETE, "/api/v1/sql"),
            (Method::POST, "/api/v1/sql/"),
            (Method::POST, "/api/v1/sql/../../stats"),
            (Method::POST, "/api/v1/SQL"),
            (Method::GET, "/"),
        ];
        for (method, path) in others {
            assert_eq!(ask(method.clone(), path).await, not_found, "{method} {path}");
        }
        // Asked from outside, the reader answers some of those: it is here that they are not asked.
        for path in ["/stats", "/metrics", "/api/v1/version", "/readyz"] {
            assert_eq!(sent(&endpoint, Request::get(path), "").await.0, StatusCode::OK, "{path}");
        }
        assert_eq!(asked(&endpoint, legacy("tools/list", json!({}))).await.0, StatusCode::OK);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_call_is_the_question_it_would_be_from_outside_with_the_callers_own_token() {
        let (tokens, file) = tokens("outside");
        let closed = reader_of_two("outside", Some(tokens), Readers::default()).await;
        let ask = |authorization: &'static str, tool: &'static str, arguments: Value| {
            let closed = closed.clone();
            async move {
                let (request, body) = call(tool, arguments);
                let (status, said) = asked(&closed, (request.header("authorization", authorization), body)).await;
                assert_eq!(status, StatusCode::OK, "{said}");
                (said["result"]["isError"].as_bool().unwrap(), text_of(&said))
            }
        };
        let count = |table: &str| json!({"sql": format!("select count(*) as n from {table}")});
        // The tables its token may ask of, and no other.
        let (failed, said) = ask("Bearer ask-acme", "list_tables", json!({})).await;
        assert!(!failed && said.to_string().contains("acme.logs") && !said.to_string().contains("other"), "{said}");
        let (failed, said) = ask("Bearer all of it", "list_tables", json!({})).await;
        assert!(!failed && said.to_string().contains("acme.logs") && said.to_string().contains("other.logs"), "{said}");
        // A question of its workspace is answered, and counted by the reader as the one question it is.
        let questions = || closed.served.ended.load(Relaxed);
        let before = questions();
        let (failed, said) = ask("Bearer ask-acme", "query_sql", count("acme.logs")).await;
        assert!(!failed && said["rows"][0][0] == 0, "{said}");
        assert_eq!(questions(), before + 1);
        // The header goes on as it came, as the reader itself reads one.
        let (failed, said) = ask("bearer   ask-acme  ", "query_sql", count("acme.logs")).await;
        assert!(!failed, "{said}");
        // A question, a plan and a description of another workspace's table are refused as the reader refuses them, and say where a token is set here.
        for (tool, arguments) in [("query_sql", count("other.logs")), ("explain_query", count("other.logs")), ("describe_table", json!({"table": "other.logs"}))] {
            let (failed, said) = ask("Bearer ask-acme", tool, arguments.clone()).await;
            assert!(failed && said["kind"] == "token" && said["error"].as_str().unwrap().contains(crate::NOT_FOR), "{tool}: {said}");
            assert_eq!(said["hint"], TOKEN_HINT, "{tool}");
            let (failed, said) = ask("Bearer all of it", tool, arguments).await;
            assert!(!failed, "{tool}: {said}");
        }
        std::fs::remove_file(&file).unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_call_that_finds_every_place_taken_is_told_busy_as_a_question_is() {
        let endpoint = endpoint(Readers { at_once: Some(1), ..Readers::default() });
        endpoint.mcp.told(Settings { asked_again: 0, ..Settings::default() });
        let holder = {
            let endpoint = endpoint.clone();
            tokio::spawn(async move { sent(&endpoint, Request::post("/api/v1/sql"), &json!({"query": LONG}).to_string()).await })
        };
        while endpoint.served.under_way.load(Relaxed) < 1 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        // What a question is told then, to the byte: what an answer with no way out is told too.
        let there = handle(endpoint.clone(), Request::post("/api/v1/sql").body(Full::new(Bytes::from(r#"{"query": "select 1 as one"}"#))).unwrap()).await.unwrap();
        let here = busy();
        assert_eq!((here.status(), here.headers().get("retry-after"), here.headers().get("content-type")), (there.status(), there.headers().get("retry-after"), there.headers().get("content-type")));
        assert_eq!(there.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(whole(here).await, whole(there).await);
        // A call is told the same, as its result.
        let (status, said) = asked(&endpoint, call("query_sql", json!({"sql": "select 1 as one"}))).await;
        assert!(status == StatusCode::OK && said["result"]["isError"] == true, "{said}");
        let said = text_of(&said);
        assert_eq!((said["kind"].as_str(), said["error"].as_str(), said["retry_after_s"].as_u64()), (Some("busy"), Some(BUSY), Some(1)), "{said}");
        assert_eq!(counted(&endpoint, "siglake_query_mcp_requests{era=\"legacy\",method=\"tools/call\",outcome=\"tool_error\"}"), Some(1));
        // What asks nothing of the reader is answered all the while.
        assert_eq!(asked(&endpoint, legacy("tools/list", json!({}))).await.0, StatusCode::OK);
        holder.abort();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn answers_on_their_way_are_as_many_as_the_reader_has_places() {
        let endpoint = endpoint(Readers { at_once: Some(2), ..Readers::default() });
        endpoint.mcp.told(Settings { asked_again: 0, ..Settings::default() });
        let one = || call("query_sql", json!({"sql": "select 1 as one"}));
        let on_their_way = || (counted(&endpoint, "siglake_query_mcp_answers_on_their_way"), counted(&endpoint, "siglake_query_mcp_answers_on_their_way_limit"));
        assert_eq!(on_their_way(), (Some(0), Some(2)));
        // Two answers made, and not taken by their askers.
        let (first, second) = (replied(&endpoint, one()).await, replied(&endpoint, one()).await);
        assert_eq!((first.status(), second.status()), (StatusCode::OK, StatusCode::OK));
        assert_eq!(on_their_way(), (Some(2), Some(2)));
        // No question is under way, and a third call is told busy all the same, in a question's words: nothing is asked for it.
        let questions = endpoint.served.ended.load(Relaxed);
        let (status, said) = asked(&endpoint, one()).await;
        assert!(status == StatusCode::OK && said["result"]["isError"] == true, "{said}");
        assert_eq!((text_of(&said)["kind"].as_str(), text_of(&said)["error"].as_str()), (Some("busy"), Some(BUSY)));
        assert_eq!((endpoint.served.ended.load(Relaxed), endpoint.served.refused.load(Relaxed)), (questions, 0));
        // What asks nothing of the reader has no need of a way out, and a question at the reader's own address none either.
        assert_eq!(asked(&endpoint, legacy("tools/list", json!({}))).await.0, StatusCode::OK);
        assert_eq!(sent(&endpoint, Request::post("/api/v1/sql"), r#"{"query": "select 1 as one"}"#).await.0, StatusCode::OK);
        // One let go of, as an asker that has gone lets go of it: a call is answered, and its answer taken to its end leaves its way free.
        drop(first);
        assert_eq!(on_their_way(), (Some(1), Some(2)));
        let (status, said) = asked(&endpoint, one()).await;
        assert!(status == StatusCode::OK && said["result"]["isError"] == false, "{said}");
        assert_eq!(on_their_way(), (Some(1), Some(2)));
        assert!(whole(second).await.contains("\"one\""));
        assert_eq!(on_their_way(), (Some(0), Some(2)));
        // The messages of a batch each have one: with two ways, the third call of a batch is told busy.
        let several = Value::Array((0..3).map(|id| json!({"jsonrpc": "2.0", "id": id, "method": "tools/call", "params": {"name": "query_sql", "arguments": {"sql": "select 1 as one"}}})).collect()).to_string();
        let response = replied(&endpoint, (Request::post(PATH), several)).await;
        assert_eq!(on_their_way(), (Some(2), Some(2)));
        let said: Value = serde_json::from_str(&whole(response).await).unwrap();
        assert_eq!(said.as_array().unwrap().iter().map(|answer| answer["result"]["isError"].as_bool().unwrap()).collect::<Vec<_>>(), [false, false, true]);
        assert_eq!(on_their_way(), (Some(0), Some(2)));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_answer_whose_asker_takes_nothing_is_let_go_of_with_its_way_out() {
        let taken = Duration::from_millis(300);
        let endpoint = endpoint(Readers { at_once: Some(2), taken, ..Readers::default() });
        let on_their_way = || counted(&endpoint, "siglake_query_mcp_answers_on_their_way");
        // An answer of several pieces.
        let rows = |closing: &Closing, version: hyper::Version| {
            let (request, body) = call("query_sql", json!({"sql": "select repeat('x', 1000) as s from generate_series(1, 300)", "max_rows": 300, "max_bytes": 1 << 20}));
            (request.version(version).extension(closing.clone()), body)
        };
        let carries = |closing: &Closing| *closing.0.carries.lock().unwrap();
        // On a connection of HTTP/1: a piece is taken and then nothing, and the connection is told to close.
        let closing = Closing::default();
        let response = replied(&endpoint, rows(&closing, hyper::Version::HTTP_11)).await;
        assert_eq!((response.status(), on_their_way()), (StatusCode::OK, Some(1)));
        let length = response.body().size_hint().exact().unwrap() as usize;
        assert!(length > 4 * PIECE, "{length}");
        let mut body = response.into_body();
        assert_eq!(body.frame().await.unwrap().unwrap().data_ref().map(Bytes::len), Some(PIECE));
        assert_eq!(on_their_way(), Some(1));
        tokio::time::timeout(Duration::from_secs(5), closing.0.close.notified()).await.expect("the connection was not told to close");
        assert_eq!(on_their_way(), Some(0));
        // What its asker finds, if it is there after all: the reply ended short.
        assert!(matches!(body.frame().await, Some(Err(Cut))));
        assert!(body.frame().await.is_none());
        // On a connection of HTTP/2 that carries another request: counted among its untaken replies until it is let go of.
        let closing = Closing::default();
        let (_this, _another) = (closing.request(), closing.request());
        let response = replied(&endpoint, rows(&closing, hyper::Version::HTTP_2)).await;
        assert_eq!(on_their_way(), Some(1));
        let began = Instant::now();
        while carries(&closing).untaken == 0 {
            assert!(began.elapsed() < Duration::from_secs(5), "not counted as untaken");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!((on_their_way(), carries(&closing).untaken, carries(&closing).in_flight), (Some(0), 1, 2));
        assert!(tokio::time::timeout(Duration::from_millis(50), closing.0.close.notified()).await.is_err(), "closed under what else it carries");
        drop(response);
        assert_eq!(carries(&closing).untaken, 0);
        // An asker that takes a piece now and then, however slowly, takes the whole.
        let closing = Closing::default();
        let response = replied(&endpoint, rows(&closing, hyper::Version::HTTP_11)).await;
        // Its own length: an answer says how long the answering took, in digits that differ.
        let length = response.body().size_hint().exact().unwrap() as usize;
        let mut body = response.into_body();
        let mut bytes = 0;
        while let Some(piece) = body.frame().await {
            bytes += piece.expect("cut under an asker that takes it").data_ref().map_or(0, Bytes::len);
            assert_eq!(on_their_way(), Some(u64::from(bytes < length)));
            tokio::time::sleep(taken / 5).await;
        }
        assert_eq!(bytes, length);
        assert!(tokio::time::timeout(taken * 2, closing.0.close.notified()).await.is_err(), "told to close for an answer that was taken");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn what_is_counted_of_the_protocol_is_named_by_the_reader_alone() {
        let (tokens, file) = tokens("counted");
        let closed = reader_of_two("counted", Some(tokens), Readers::default()).await;
        let ask = |(request, body): (hyper::http::request::Builder, String)| {
            let closed = closed.clone();
            async move { asked(&closed, (request.header("authorization", "Bearer ask-acme"), body)).await.0 }
        };
        assert_eq!(ask(modern("tools/list", json!({}))).await, StatusCode::OK);
        assert_eq!(ask(modern("server/discover", json!({}))).await, StatusCode::OK);
        assert_eq!(ask(legacy("initialize", json!({"protocolVersion": "2025-11-25"}))).await, StatusCode::OK);
        assert_eq!(ask(call("query_sql", json!({"sql": "select count(*) as n from acme.logs"}))).await, StatusCode::OK);
        assert_eq!(ask(call("query_sql", json!({"sql": "select count(*) as n from other.logs"}))).await, StatusCode::OK);
        assert_eq!(ask(call("acme.logs\"} 1\nsiglake_query_mcp_requests{era=\"made up", json!({}))).await, StatusCode::OK);
        // A method no server has, named as a line of what is counted would be.
        let made_up = "acme.logs\"} 7 # {le=\"1\",workspace=\"other";
        let (request, body) = modern(made_up, json!({}));
        assert_eq!(ask((request, body)).await, StatusCode::NOT_FOUND);
        assert_eq!(ask(legacy("acme/made-up\n", json!({}))).await, StatusCode::OK);
        assert_eq!(ask((Request::post(PATH), json!({"jsonrpc": "2.0", "method": "notifications/acme.logs"}).to_string())).await, StatusCode::ACCEPTED);
        assert_eq!(ask((Request::post(PATH).header("mcp-protocol-version", "acme.logs"), "{}".into())).await, StatusCode::BAD_REQUEST);
        assert_eq!(asked(&closed, legacy("tools/list", json!({}))).await.0, StatusCode::UNAUTHORIZED);
        // Read by a scrape that bears no token: every line of the protocol is there, and nothing in any is of a caller's making.
        let (status, metrics) = sent(&closed, Request::get("/metrics"), "").await;
        assert_eq!(status, StatusCode::OK);
        let ours: Vec<&str> = metrics.lines().filter(|line| line.contains("mcp")).collect();
        for line in [
            r#"siglake_query_mcp_requests{era="modern",method="tools/list",outcome="ok"} 1"#,
            r#"siglake_query_mcp_requests{era="modern",method="server/discover",outcome="ok"} 1"#,
            r#"siglake_query_mcp_requests{era="legacy",method="initialize",outcome="ok"} 1"#,
            r#"siglake_query_mcp_requests{era="legacy",method="tools/call",outcome="ok"} 1"#,
            r#"siglake_query_mcp_requests{era="legacy",method="tools/call",outcome="tool_error"} 1"#,
            r#"siglake_query_mcp_requests{era="legacy",method="tools/call",outcome="error"} 1"#,
            r#"siglake_query_mcp_requests{era="modern",method="other",outcome="error"} 1"#,
            r#"siglake_query_mcp_requests{era="legacy",method="other",outcome="error"} 1"#,
            r#"siglake_query_mcp_requests{era="legacy",method="notification",outcome="accepted"} 1"#,
            r#"siglake_query_mcp_refused{why="header"} 1"#,
            r#"siglake_query_mcp_refused{why="token"} 1"#,
            r#"siglake_query_mcp_refused{why="origin"} 0"#,
            "siglake_query_mcp_answers_on_their_way 0",
        ] {
            assert!(ours.contains(&line), "{line} is not among {ours:#?}");
        }
        assert_eq!(ours.len(), 9 + REFUSED.len() + 2, "{ours:#?}");
        for line in &ours {
            let labels = line.split_once('{').map_or("", |(_, rest)| rest.split_once('}').unwrap().0);
            for label in labels.split(',').filter(|label| !label.is_empty()) {
                let (name, value) = label.split_once('=').unwrap();
                let value = value.trim_matches('"');
                let known: &[&str] = match name {
                    "era" => &ERAS,
                    "method" => &METHODS,
                    "outcome" => &OUTCOMES,
                    "why" => &REFUSED,
                    other => panic!("a label {other} in {line}"),
                };
                assert!(known.contains(&value), "{line}");
            }
            assert!(!line.contains("acme") && !line.contains("other.") && !line.contains("made"), "{line}");
        }
        std::fs::remove_file(&file).unwrap();
    }

    /// A request to the protocol's address as it goes over a connection of
    /// its own, which is closed after it.
    fn posted(headers: &[(&str, &str)], body: &str) -> String {
        let mut request = format!("POST {PATH} HTTP/1.1\r\nhost: reader\r\nconnection: close\r\ncontent-type: application/json\r\ncontent-length: {}\r\n", body.len());
        for (name, value) in headers {
            request += &format!("{name}: {value}\r\n");
        }
        request + "\r\n" + body
    }

    /// The status of a reply read off a connection to its end, and its body.
    fn parted(reply: &str) -> (u16, String) {
        let (head, body) = reply.split_once("\r\n\r\n").unwrap_or((reply, ""));
        assert!(!head.to_ascii_lowercase().contains("transfer-encoding"), "sent in parts: {head}");
        (head.split(' ').nth(1).and_then(|status| status.parse().ok()).unwrap_or(0), body.to_string())
    }

    /// An answer without what differs from one asking to the next: how long
    /// the reader says the answering took.
    fn timeless(answer: &str) -> String {
        let mut rest = answer;
        let mut timeless = String::new();
        while let Some(at) = rest.find("elapsed_ms") {
            let (before, after) = rest.split_at(at + "elapsed_ms".len());
            timeless += before;
            let number = after.find(|c: char| c.is_ascii_digit()).unwrap_or(after.len());
            timeless += &after[..number];
            rest = after[number..].trim_start_matches(|c: char| c.is_ascii_digit() || matches!(c, '.' | 'e' | 'E' | '+' | '-'));
        }
        timeless + rest
    }

    #[test]
    fn a_model_is_told_over_http_what_the_program_an_agents_host_starts_tells_it() {
        assert_eq!(timeless(r#"{"elapsed_ms":1.25e-3},\"elapsed_ms\":17}"#), r#"{"elapsed_ms":},\"elapsed_ms\":}"#);
        let (tokens, file) = tokens("same");
        let asker = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
        let reader = asker.block_on(reader_of_two("same", Some(tokens), Readers { time: Some(Duration::from_secs(2)), ..Readers::default() }));
        reader.mcp.told(Settings::of(true, Vec::new(), 10_000, 1 << 20, Some(Duration::from_secs(2))));
        let (at, questions) = served(reader, 2);
        // The program an agent's host starts, told this reader's address and a token, with what the reader here was told a call may take.
        let resolved = siglake_client::config::Resolved { endpoint: format!("http://{at}"), token: Some("ask-acme".into()), ca_file: None, said_by: "a test".into(), token_withheld: None, connect_timeout: Duration::from_secs(5) };
        let started = Server::new(Client::new(&resolved).unwrap(), Settings::of(true, Vec::new(), 10_000, 1 << 20, Some(Duration::from_secs(2))).limits, 2);
        let call = |tool: &str, arguments: Value| ("tools/call", json!({"name": tool, "arguments": arguments}));
        let asked = [
            ("server/discover", json!({})),
            ("initialize", json!({"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "a test", "version": "0"}})),
            ("ping", json!({})),
            ("tools/list", json!({})),
            ("resources/list", json!({})),
            ("resources/templates/list", json!({})),
            ("resources/read", json!({"uri": siglake_client::mcp::GUIDE_URI})),
            ("resources/read", json!({"uri": "siglake://another"})),
            ("prompts/list", json!({})),
            call("list_tables", json!({})),
            call("describe_table", json!({"table": "acme.logs"})),
            call("query_sql", json!({"sql": "select count(*) as n, 'a' as word from acme.logs"})),
            call("query_sql", json!({"sql": "select value, value * 1.5 as more, repeat('é', 3) as text from generate_series(1, 40)", "max_rows": 7})),
            call("query_sql", json!({"sql": "select repeat('x', 200) as s from generate_series(1, 400)", "max_rows": 400, "max_bytes": 3000})),
            call("explain_query", json!({"sql": "select count(*) as n from acme.logs where severity_number > 8"})),
            // A failure of each kind a call here can come to: the question's own, a table that is not there, a token that is not for it, the time.
            call("query_sql", json!({"sql": "select nope from acme.logs"})),
            call("query_sql", json!({"sql": "select from where"})),
            call("query_sql", json!({"sql": "select count(*) from acme.nowhere"})),
            call("describe_table", json!({"table": "acme.nowhere"})),
            call("query_sql", json!({"sql": "select count(*) as n from other.logs"})),
            call("explain_query", json!({"sql": "select count(*) as n from other.logs"})),
            call("query_sql", json!({"sql": LONG, "timeout_seconds": 1})),
            call("query_sql", json!({"sql": "select 1", "no_such_argument": true})),
            call("no_such_tool", json!({})),
        ];
        let (mut told, mut not_for) = (0, 0);
        for (method, params) in &asked {
            for modern in [true, false] {
                let mut params = params.clone();
                let mut headers = vec![("authorization", "Bearer ask-acme".to_string())];
                if modern {
                    params["_meta"] = meta();
                    headers.extend([("mcp-protocol-version", MODERN.to_string()), ("mcp-method", method.to_string())]);
                    headers.extend(params.get("name").or(params.get("uri")).and_then(Value::as_str).map(|names| ("mcp-name", names.to_string())));
                } else {
                    headers.push(("mcp-protocol-version", "2025-06-18".to_string()));
                }
                // The id written as few programs would write it, to be said back so.
                let body = format!(r#"{{"jsonrpc":"2.0","id":1.0e0,"method":{},"params":{params}}}"#, json!(method));
                let headers: Vec<(&str, &str)> = headers.iter().map(|(name, value)| (*name, value.as_str())).collect();
                let (status, over_http) = parted(&over_the_wire(at, posted(&headers, &body)));
                let by_the_program = asker.block_on(started.answer_as(&serde_json::from_str(&body).unwrap(), id_as_written(&body))).unwrap();
                assert!(over_http.contains(r#""id":1.0e0"#), "{over_http}");
                assert!(matches!(status, 200 | 404), "{status}: {over_http}");
                let parsed: Value = serde_json::from_str(&by_the_program).unwrap();
                let refused_for_its_token = parsed["result"]["isError"] == true && text_of(&parsed)["kind"] == "token";
                assert!(refused_for_its_token || !params.to_string().contains("other.logs"), "{by_the_program}");
                if !refused_for_its_token {
                    assert_eq!(timeless(&over_http), timeless(&by_the_program), "{method} {params}");
                } else {
                    // The one thing told otherwise: where the token is set, which each says of itself.
                    not_for += 1;
                    let (over_http, by_the_program): (Value, Value) = (serde_json::from_str(&over_http).unwrap(), parsed);
                    let (mut here, mut there) = (text_of(&over_http), text_of(&by_the_program));
                    assert_eq!((here["kind"].as_str(), here["hint"].as_str()), (Some("token"), Some(TOKEN_HINT)), "{here}");
                    assert!(there["hint"].as_str().unwrap().contains("SIGLAKE_TOKEN"), "{there}");
                    here.as_object_mut().unwrap().remove("hint");
                    there.as_object_mut().unwrap().remove("hint");
                    assert_eq!(here, there);
                    let without_text = |mut answer: Value| {
                        answer["result"]["content"][0]["text"] = Value::Null;
                        answer
                    };
                    assert_eq!(without_text(over_http), without_text(by_the_program));
                }
                told += 1;
            }
        }
        // The two of another workspace's table and the one that names a table by no workspace, in each revision.
        assert_eq!((told, not_for), (48, 6));
        questions.shutdown_timeout(Duration::from_secs(2));
        std::fs::remove_file(&file).unwrap();
    }

    fn until(what: &str, within: Duration, mut is: impl FnMut() -> bool) {
        let began = Instant::now();
        while !is() {
            assert!(began.elapsed() < within, "{what}: not within {within:?}");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    fn long_call() -> String {
        call("query_sql", json!({"sql": LONG, "timeout_seconds": 300})).1
    }

    fn says(at: SocketAddr, line: &str) -> bool {
        over_the_wire(at, get("/metrics")).lines().any(|said| said == line)
    }

    #[test]
    fn a_call_whose_asker_has_gone_ends_its_question_and_frees_its_place() {
        use std::io::Write;
        let (at, questions) = served(endpoint(Readers::default()), 2);
        // Over HTTP/1.1: the connection is closed under the call.
        let mut gone = std::net::TcpStream::connect(at).unwrap();
        gone.write_all(posted(&[], &long_call()).replace("connection: close\r\n", "").as_bytes()).unwrap();
        until("the call's question is under way", Duration::from_secs(5), || under_way(at, 1));
        std::thread::sleep(Duration::from_millis(100));
        drop(gone);
        until("the question of a call whose asker went is ended", Duration::from_secs(2), || under_way(at, 0));
        // Over HTTP/2: the call's stream is reset, and the connection stays for what else is asked on it.
        let asker = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
        asker.block_on(async {
            use hyper_util::rt::{TokioExecutor, TokioIo};
            let stream = tokio::net::TcpStream::connect(at).await.unwrap();
            let (mut ask, connection) = hyper::client::conn::http2::Builder::new(TokioExecutor::new()).handshake(TokioIo::new(stream)).await.unwrap();
            let connection = tokio::spawn(connection);
            let post = |body: String| Request::post(format!("http://{at}{PATH}")).header("content-type", "application/json").body(Full::new(Bytes::from(body))).unwrap();
            let asking = tokio::spawn(ask.send_request(post(long_call())));
            tokio::task::spawn_blocking(move || until("the call's question is under way", Duration::from_secs(5), || under_way(at, 1))).await.unwrap();
            tokio::time::sleep(Duration::from_millis(100)).await;
            asking.abort();
            assert!(asking.await.unwrap_err().is_cancelled());
            tokio::task::spawn_blocking(move || until("the question of a call whose stream was reset is ended", Duration::from_secs(2), || under_way(at, 0))).await.unwrap();
            let other = ask.send_request(post(legacy("tools/list", json!({})).1)).await.expect("the connection is there");
            assert_eq!((other.status(), other.version()), (StatusCode::OK, hyper::Version::HTTP_2));
            assert!(!connection.is_finished());
        });
        // Each was a question, and ended as one whose asker went does.
        assert!(says(at, "siglake_query_questions 2") && says(at, "siglake_query_questions_failed 2") && says(at, "siglake_query_mcp_answers_on_their_way 0"), "{}", over_the_wire(at, get("/metrics")));
        questions.shutdown_timeout(Duration::from_secs(2));
    }

    #[tokio::test]
    async fn an_answer_is_handed_over_a_piece_in_a_turn_of_its_connections_task() {
        use hyper::body::Body as _;
        struct Woken(AtomicU64);
        impl std::task::Wake for Woken {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Relaxed);
            }
        }
        let woken = Arc::new(Woken(AtomicU64::new(0)));
        let waker = std::task::Waker::from(woken.clone());
        let mut turn = std::task::Context::from_waker(&waker);
        let mut body = said(StatusCode::OK, "x".repeat(2 * PIECE + 1), Vec::new(), None).into_body();
        let mut asked = |turn: &mut std::task::Context<'_>| match Pin::new(&mut body).poll_frame(turn) {
            std::task::Poll::Ready(Some(Ok(piece))) => Some(piece.into_data().unwrap_or_default().len()),
            std::task::Poll::Ready(other) => panic!("the answer ended early: cut {}", other.is_some()),
            std::task::Poll::Pending => None,
        };
        // A piece, and then no more in the same turn: the task has asked for another turn, after whatever else waits for its thread.
        assert_eq!((asked(&mut turn), woken.0.load(Relaxed)), (Some(PIECE), 0));
        assert_eq!((asked(&mut turn), woken.0.load(Relaxed)), (None, 1));
        assert_eq!((asked(&mut turn), woken.0.load(Relaxed)), (Some(PIECE), 1));
        assert_eq!((asked(&mut turn), woken.0.load(Relaxed)), (None, 2));
        // The last piece ends the answer, and no turn is waited for after it.
        assert_eq!((asked(&mut turn), woken.0.load(Relaxed)), (Some(1), 2));
        assert!(matches!(Pin::new(&mut body).poll_frame(&mut turn), std::task::Poll::Ready(None)));
        assert_eq!(woken.0.load(Relaxed), 2);
    }

    #[test]
    fn a_request_is_answered_on_the_threads_questions_are_answered_on() {
        use std::io::Write;
        let endpoint = endpoint(Readers::default());
        let (at, questions) = served(endpoint.clone(), 2);
        let run = || endpoint.work_run.load(Relaxed);
        let list = || posted(&[], &legacy("tools/list", json!({})).1);
        // What asks the reader nothing is work begun on those threads all the same: one piece of it.
        assert!(over_the_wire(at, list()).starts_with("HTTP/1.1 200"));
        assert_eq!(run(), 1);
        // With every one of those threads taken it waits for one,
        let taken = every_thread_taken(&questions, 2);
        let mut asker = std::net::TcpStream::connect(at).unwrap();
        asker.write_all(list().as_bytes()).unwrap();
        std::thread::sleep(Duration::from_millis(300));
        assert_eq!(run(), 1);
        // while the reader takes requests as it did, and turns away at the door what it turns away there.
        assert!(over_the_wire(at, get("/api/v1/version")).starts_with("HTTP/1.1 200"));
        assert!(over_the_wire(at, get(PATH)).starts_with("HTTP/1.1 405"));
        assert_eq!(run(), 1);
        // Given a thread, it is answered.
        drop(taken);
        let mut reply = String::new();
        asker.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        std::io::Read::read_to_string(&mut asker, &mut reply).unwrap();
        assert!(reply.starts_with("HTTP/1.1 200") && run() == 2, "{reply}");
        questions.shutdown_timeout(Duration::from_secs(2));
    }

    #[test]
    fn a_call_that_waits_to_ask_again_and_whose_asker_goes_asks_no_more() {
        use std::io::Write;
        let (at, questions) = served(endpoint(Readers { at_once: Some(1), ..Readers::default() }), 2);
        // The one place is taken, by a question at the reader's own address.
        let mut holder = std::net::TcpStream::connect(at).unwrap();
        holder.write_all(post("application/json", &json!({"query": LONG}).to_string()).replace("connection: close\r\n", "").as_bytes()).unwrap();
        until("the question is under way", Duration::from_secs(5), || under_way(at, 1));
        // A call finds the reader busy, and waits a second to ask again as the reader said to.
        let mut gone = std::net::TcpStream::connect(at).unwrap();
        gone.write_all(posted(&[], &long_call()).replace("connection: close\r\n", "").as_bytes()).unwrap();
        until("the call's question is refused once", Duration::from_secs(5), || says(at, "siglake_query_questions_refused 1"));
        // Its asker goes while it waits, and then the place comes free.
        std::thread::sleep(Duration::from_millis(200));
        drop(gone);
        std::thread::sleep(Duration::from_millis(200));
        drop(holder);
        until("the place is free", Duration::from_secs(2), || under_way(at, 0));
        // The call does not ask again: for longer than it would have waited twice over, nothing is under way and nothing more was refused.
        let began = Instant::now();
        while began.elapsed() < Duration::from_millis(2600) {
            assert!(under_way(at, 0), "a question begun for a call whose asker had gone");
            std::thread::sleep(Duration::from_millis(100));
        }
        assert!(says(at, "siglake_query_questions 1") && says(at, "siglake_query_questions_refused 1") && says(at, "siglake_query_mcp_answers_on_their_way 0"), "{}", over_the_wire(at, get("/metrics")));
        // An asker that stays is answered once the place is free: asked again is what the call does.
        let (status, said) = parted(&over_the_wire(at, posted(&[], &call("query_sql", json!({"sql": "select 1 as one"})).1)));
        assert!(status == 200 && said.contains("one") && said.contains(r#""isError":false"#), "{said}");
        questions.shutdown_timeout(Duration::from_secs(2));
    }
}
