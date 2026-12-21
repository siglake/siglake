//! A reader asks the other readers of its deployment for the parts of a
//! question, and puts what they give with its own part.
//!
//! A reader that was told which readers are its peers ([`Asks`]) answers a
//! question in parts where the question gains by it: one that
//! [`crate::shared::alone`] does not leave to one reader, of one table,
//! forecast to read as much as the reader's floor or more
//! ([`crate::provider::LogsTable::bytes_within`]), and that the table's
//! list does not answer by itself ([`crate::shared::answered_whole`]). What
//! follows is [`crate::Engine`]'s, where a question's plan is made:
//!
//! - Every peer at hand is asked for a part at once, before the reader
//!   plans its own, which is part 0: a question that its indexes answer is
//!   all planning, and asked after, the peers would begin when the asked
//!   reader had done. Each is told the instant the question was asked and
//!   the version the reader holds of the table, with the digest of its
//!   list ([`crate::shared::Sent`]), and bears the deployment's secret and
//!   the `Authorization` the question came with, as it came.
//! - A peer's reply begins when its part is planned ([`Coming::begun`]):
//!   the part's columns, the terms it was planned on and the words of its
//!   cut. The reader waits for every reply to begin, and holds each to its
//!   own part's terms and cut ([`crate::shared::Gathering`]), before there
//!   is a plan of the answer. So nothing of an answer is worked out, or
//!   sent, of parts that are not parts of one plan.
//! - A part that does not come so is run by this reader in the peer's
//!   place, at the same version: one refused (the peer is of another
//!   build, no longer has the version, is busy, was not told that it has
//!   peers), one whose peer was not reached, one planned on other terms
//!   or cut elsewhere. The question is not answered alone for it, and
//!   does not fail for it. The peer is left out of the questions of the
//!   next seconds ([`LEFT_OUT`]), unless what stood in the way is the
//!   question's own and no lack of the peer's ([`NoPart`]).
//! - In the plan of the answer a peer's part is a [`PartExec`]: the rows of
//!   its reply as they come. One that is lost before any of its rows was
//!   handed on is run here as well. One that is lost after is the
//!   question's failure ([`Lost`]): what was worked out of its rows cannot
//!   be taken back. Such a question is asked again of this reader alone,
//!   once, where nothing of its answer was given to its asker.
//!
//! - This reader says when the question's time is over, and lets go of
//!   every part then. A part is told the time its question has left and a
//!   little more ([`crate::shared::PART_OVER`]): its own time is for a
//!   reader that asked and is gone without a word.
//!
//! What a reader does not do: ask a part a second time of another peer,
//! or of the same; tell a peer that is slow from one that works (an
//! aggregate's part sends nothing until it is done), so that the
//! question's own time is the only limit of a part's; or look anywhere
//! for its peers, which are the addresses it was started with.

use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use arrow::array::RecordBatch;
use arrow::buffer::Buffer;
use arrow::datatypes::SchemaRef;
use arrow::ipc::reader::StreamDecoder;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, LexOrdering, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties};
use hyper::header::{HeaderName, HeaderValue};
use serde_json::{json, Value};
use siglake_client::config::Resolved;
use siglake_client::http::{Client, Reply};

use crate::forms::{Form, PART_ENDED, PART_ROWS};
use crate::shared::{At, Kind, Peers, Sent, CUT, MOST_PARTS, PART_OVER, PEER, TERMS};

/// How long a peer that gave no part of a question is left out of the
/// questions that follow: asked again then, it is found to answer or not.
pub const LEFT_OUT: Duration = Duration::from_secs(5);

/// The bytes a question is forecast to read from which it is asked in
/// parts, unless the reader is told: below it a question is one reader's,
/// and costs no asking.
pub const FLOOR: u64 = 1 << 30;

/// How long a connection to a peer is waited for. Peers are a deployment's
/// own readers, a network's hop away: one that is not reached in this is
/// away, and its part is run by the reader that asked.
const CONNECT_WITHIN: Duration = Duration::from_secs(1);

/// The bytes before a frame's own: its kind, and how many they are.
const FRAME_HEAD: usize = 9;

/// The most bytes a frame of a part's reply says it has. A reader writes a
/// frame for the columns, one for each batch of rows and one for the end
/// ([`crate::forms::Written`]), so a frame is a batch at the most; one that
/// says more is not a frame, and is not waited for.
const MOST_OF_A_FRAME: u64 = 1 << 30;

/// The most that is read of a reply that is no part, for its words.
const MOST_SAID: usize = 2048;

/// What is said when a lock of this module is found poisoned: nothing
/// that holds one can panic.
const HELD: &str = "what is kept of a peer";

/// The readers a reader asks for the parts of its questions, and what it
/// asks them with.
pub struct Asks {
    peers: Vec<Arc<Peer>>,
    /// The deployment's secret, as each request for a part bears it.
    secret: HeaderValue,
    /// A question forecast to read fewer bytes than this is one reader's.
    floor: u64,
    /// How long a peer that gave no part is left out.
    left_out: Duration,
}

impl fmt::Debug for Asks {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let said: Vec<&str> = self.peers.iter().map(|peer| peer.said.as_str()).collect();
        write!(f, "Asks({said:?}, a secret, from {} bytes)", self.floor)
    }
}

/// One of them.
pub(crate) struct Peer {
    /// Its address, as this reader was told it.
    said: String,
    client: Client,
    /// The instant it is left out until, when it is.
    out: Mutex<Option<Instant>>,
}

impl Peer {
    fn at_hand(&self, now: Instant) -> bool {
        let out = *self.out.lock().expect(HELD);
        out.is_none_or(|until| now >= until)
    }
}

impl Asks {
    /// Of the readers at the addresses `named` (`http://host:port`, or
    /// `https://`), which are the other readers of this one's deployment
    /// and not itself, asked with the secret `peers` holds. `floor` is the
    /// bytes a question is forecast to read from which it is asked in
    /// parts. An address that is none is refused in words that say which.
    pub fn named(named: &[String], peers: &Peers, floor: u64) -> anyhow::Result<Asks> {
        let mut clients = Vec::new();
        for address in named {
            let resolved = Resolved { endpoint: address.clone(), token: None, ca_file: None, said_by: "what the reader was started with (--peers)".into(), token_withheld: None, connect_timeout: CONNECT_WITHIN };
            let client = Client::new(&resolved).map_err(|failure| anyhow::anyhow!("a peer's address: {}", failure.message))?;
            clients.push((client.target.url(), client));
        }
        anyhow::ensure!(!clients.is_empty(), "no peer is named");
        // With this reader's own, a part each.
        anyhow::ensure!(clients.len() < MOST_PARTS, "{} peers are named, and a question is of {MOST_PARTS} parts at the most, the asked reader's own among them", clients.len());
        Ok(Asks::of(clients, peers, floor, LEFT_OUT))
    }

    /// Of `clients`, each with what it is called: readers reached however
    /// the client reaches them, which for a test is in its own process.
    pub(crate) fn of(clients: Vec<(String, Client)>, peers: &Peers, floor: u64, left_out: Duration) -> Asks {
        // A part's reply is waited for as long as its question may take
        // and no longer, which is the question's to say and not the
        // client's: an aggregate's part sends nothing while it works.
        let peers_of = clients.into_iter().map(|(said, client)| Arc::new(Peer { said, client: client.waiting(None), out: Mutex::new(None) })).collect();
        Asks { peers: peers_of, secret: peers.borne(), floor, left_out }
    }

    /// The bytes a question is forecast to read from which it is asked in
    /// parts.
    pub(crate) fn floor(&self) -> u64 {
        self.floor
    }

    /// The peers a question asked now is asked of: those that are not
    /// left out.
    pub(crate) fn at_hand(&self) -> Vec<Arc<Peer>> {
        let now = Instant::now();
        self.peers.iter().filter(|peer| peer.at_hand(now)).cloned().collect()
    }

    /// `peer` gave no part of a question, or not all of one, for `why`: it
    /// is left out of the questions asked in the time that follows, unless
    /// what stood in the way is the question's own ([`NoPart`]).
    pub(crate) fn gave_none(&self, peer: &Peer, why: &NoPart) {
        if !why.questions {
            *peer.out.lock().expect(HELD) = Instant::now().checked_add(self.left_out);
        }
    }

    /// Ask `peer` for part `part` of `of` of the question `asking` says,
    /// asked at `asked_ns` with its tables at `versions`. The asking is
    /// begun here and goes on by itself; let go of, it ends, and with it
    /// the peer's work on the part.
    pub(crate) fn ask(self: &Arc<Self>, peer: &Arc<Peer>, asking: &Asking<'_>, part: usize, of: usize, asked_ns: i64, versions: &BTreeMap<String, At>) -> Asked {
        let mut client = peer.client.bearing(HeaderName::from_static(PEER), self.secret.clone());
        if let Some(bears) = asking.bears {
            client = client.bearing(hyper::header::AUTHORIZATION, bears.clone());
        }
        let mut body = json!({"query": asking.sql, "share": Sent::said(part, of, asked_ns, versions)});
        // The time the question has left is the part's, and a little more:
        // this reader says when the question's time is over, and lets go of
        // the part then ([`PART_OVER`]).
        if let Some(until) = asking.until {
            let left = until.saturating_duration_since(tokio::time::Instant::now()).saturating_add(PART_OVER);
            body["timeout_ms"] = json!((left.as_millis() as u64).max(1));
        }
        let (from, asks) = (peer.clone(), self.clone());
        let reply = tokio::spawn(async move {
            let mut reply = client.send(hyper::Method::POST, "/api/v1/sql", None, Some(body.to_string().into_bytes()), false).await.map_err(|failure| NoPart::peers(failure.message))?;
            if reply.status != 200 || reply.content_type() != Form::Part.content_type() {
                let said = reply.first(MOST_SAID).await;
                let kind = serde_json::from_slice::<Value>(&said).ok().and_then(|said| Some(said.get("kind")?.as_str()?.to_string())).unwrap_or_default();
                return Err(NoPart::said(&kind, format!("it replied {} {}: {}", reply.status, reply.content_type(), String::from_utf8_lossy(&said).trim())));
            }
            Coming::begun(from, asks, part, of, reply).await
        });
        Asked { peer: peer.clone(), part, reply: Ended(reply) }
    }
}

/// What a question is asked of the peers with, beside what the reader
/// makes of it: its words as they came, what its request bore to say who
/// asks, and when it is given up.
pub(crate) struct Asking<'a> {
    pub(crate) sql: &'a str,
    pub(crate) bears: Option<&'a HeaderValue>,
    pub(crate) until: Option<tokio::time::Instant>,
}

/// A task that is ended with whatever holds this.
struct Ended<T>(tokio::task::JoinHandle<T>);

impl<T> Drop for Ended<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// The kind a reader says of what went wrong with a part that is the
/// question's own, and no lack of the reader's: a mistake of its asker's.
/// Every reader of the question finds it, this one in its own part.
const THE_QUESTIONS: &str = "question";

/// Why a part does not come from a peer, or not all of it, and whose that
/// is. A peer is left out of the questions that follow for what it lacks:
/// it is away, busy, of another build, without the version, out of room,
/// or its reply is no part's. It is not left out for what the question
/// lacks ([`THE_QUESTIONS`]): an asker whose questions are mistaken would
/// keep every peer left out, and everybody's questions to one reader.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct NoPart {
    /// In words.
    pub(crate) why: String,
    /// Whether it is the question's own.
    pub(crate) questions: bool,
}

impl NoPart {
    /// What the peer lacks, or what is not known to be the question's.
    pub(crate) fn peers(why: impl Into<String>) -> NoPart {
        NoPart { why: why.into(), questions: false }
    }

    /// What the peer said went wrong, of the kind it said.
    fn said(kind: &str, why: String) -> NoPart {
        NoPart { why, questions: kind == THE_QUESTIONS }
    }
}

impl From<String> for NoPart {
    fn from(why: String) -> NoPart {
        NoPart::peers(why)
    }
}

impl fmt::Display for NoPart {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.why)
    }
}

/// A part that was asked of a peer, while its reply is waited for.
pub(crate) struct Asked {
    pub(crate) peer: Arc<Peer>,
    pub(crate) part: usize,
    reply: Ended<std::result::Result<Coming, NoPart>>,
}

impl Asked {
    /// The part as it comes, once its reply has begun; or why it does not
    /// come.
    pub(crate) async fn begun(mut self) -> std::result::Result<Coming, NoPart> {
        match (&mut self.reply.0).await {
            Ok(begun) => begun,
            Err(ended) => Err(NoPart::peers(format!("the asking ended without its reply: {ended}"))),
        }
    }
}

/// How a question was asked in parts, for what is said of answering it.
#[derive(Debug)]
pub(crate) struct Divided {
    /// How many parts, this reader's own among them.
    pub(crate) of: usize,
    /// Which of the places its plan is cut at.
    pub(crate) cut: Kind,
    /// The parts this reader ran in a peer's place.
    pub(crate) here: AtomicUsize,
}

impl Divided {
    pub(crate) fn said(&self) -> Value {
        json!({"of": self.of, "cut": self.cut.to_string(), "run_here": self.here.load(Relaxed)})
    }
}

/// A part's reply as it is read: its bytes in, as they arrive, and out of
/// them the batches of its Arrow stream and how the part ended. Nothing
/// here waits for anything.
pub(crate) struct Read {
    /// Bytes that are not yet a whole frame.
    held: Vec<u8>,
    decoder: StreamDecoder,
    batches: VecDeque<RecordBatch>,
    /// The rows of the batches read so far.
    rows: u64,
    /// What the last frame says, once it has come.
    ended: Option<Value>,
}

/// How a part ended, as its reply says.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Whole {
    /// Every row of the part came.
    Yes,
    /// The reader that answered it says what went wrong, and of what kind.
    No { kind: String, error: String },
}

impl fmt::Debug for Read {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Read({} rows, {} bytes of a frame, ended: {})", self.rows, self.held.len(), self.ended.is_some())
    }
}

impl Read {
    pub(crate) fn new() -> Read {
        Read { held: Vec::new(), decoder: StreamDecoder::new(), batches: VecDeque::new(), rows: 0, ended: None }
    }

    /// The next bytes of the reply. `Err` says what of them is not a
    /// part's reply.
    pub(crate) fn take(&mut self, bytes: &[u8]) -> std::result::Result<(), String> {
        if self.ended.is_some() && !bytes.is_empty() {
            return Err("more came after the reply said how the part ended".into());
        }
        self.held.extend_from_slice(bytes);
        let mut at = 0;
        while self.held.len() - at >= FRAME_HEAD {
            let kind = self.held[at];
            let length = u64::from_le_bytes(self.held[at + 1..at + FRAME_HEAD].try_into().expect("eight bytes"));
            if length > MOST_OF_A_FRAME {
                return Err(format!("a frame that says it has {length} bytes, which is more than a frame has"));
            }
            let length = length as usize;
            if self.held.len() - at - FRAME_HEAD < length {
                break;
            }
            if self.ended.is_some() {
                return Err("a frame came after the one that says how the part ended".into());
            }
            let frame = &self.held[at + FRAME_HEAD..at + FRAME_HEAD + length];
            at += FRAME_HEAD + length;
            match kind {
                PART_ROWS => {
                    let mut stream = Buffer::from(frame.to_vec());
                    while !stream.is_empty() {
                        if let Some(batch) = self.decoder.decode(&mut stream).map_err(|err| format!("its Arrow stream is not read: {err}"))? {
                            self.rows += batch.num_rows() as u64;
                            self.batches.push_back(batch);
                        }
                    }
                }
                PART_ENDED => self.ended = Some(serde_json::from_slice(frame).map_err(|err| format!("how the part ended is not read: {err}"))?),
                other => return Err(format!("a frame of the kind {other}, which is not known")),
            }
        }
        self.held.drain(..at);
        Ok(())
    }

    /// The columns of the part, with what the reply says beside them, once
    /// the first of its Arrow stream has come.
    pub(crate) fn schema(&self) -> Option<SchemaRef> {
        self.decoder.schema()
    }

    /// The next batch of rows that has come, if one has.
    pub(crate) fn next(&mut self) -> Option<RecordBatch> {
        self.batches.pop_front()
    }

    /// How the part ended, the reply's body having ended. `Err` where the
    /// reply does not say: it was cut short, within a frame or before the
    /// last one; or where what it says is not what came: its Arrow stream
    /// has no end of its own, or it counts other rows than were read.
    pub(crate) fn end(&mut self) -> std::result::Result<Whole, String> {
        if !self.held.is_empty() {
            return Err(format!("the reply was cut short within a frame, {} bytes into it", self.held.len()));
        }
        let Some(ended) = &self.ended else { return Err("the reply was cut short: it does not say how the part ended".into()) };
        if let Some(error) = ended.get("error") {
            let said = |what: &Value| what.as_str().unwrap_or_default().to_string();
            return Ok(Whole::No { kind: ended.get("kind").map(said).unwrap_or_default(), error: said(error) });
        }
        self.decoder.finish().map_err(|err| format!("the reply says the part ended whole, and its Arrow stream has no end: {err}"))?;
        match ended.get("row_count").and_then(Value::as_u64) {
            Some(rows) if rows == self.rows => Ok(Whole::Yes),
            Some(rows) => Err(format!("the reply says the part has {rows} rows, and {} came", self.rows)),
            None => Err("the reply does not say how many rows the part has".into()),
        }
    }
}

/// A peer gave some of a part of a question and not all of it, and what
/// came of it was handed on: the question's failure. Or this reader could
/// not run a part in a peer's place. Either way the question is asked
/// again of this reader alone where nothing of its answer was given
/// ([`crate::Unanswered::Peer`]).
#[derive(Debug, Clone)]
pub(crate) struct Lost {
    /// The peer, as its address was said to this reader.
    pub(crate) from: String,
    /// Which part, of how many.
    pub(crate) part: usize,
    pub(crate) of: usize,
    pub(crate) why: String,
}

impl fmt::Display for Lost {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "part {} of {} of the question was asked of the reader at {} and was lost: {}", self.part, self.of, self.from, self.why)
    }
}

impl std::error::Error for Lost {}

/// Whether `err` is of a part that was lost ([`Lost`]), wherever among
/// its causes.
pub(crate) fn lost(err: &DataFusionError) -> bool {
    std::iter::successors(Some(err as &(dyn std::error::Error + 'static)), |cause| cause.source()).any(|cause| cause.is::<Lost>())
}

/// A part as it comes from a peer: its reply has begun, and has said the
/// terms the part was planned on and the words of its cut.
pub(crate) struct Coming {
    from: Arc<Peer>,
    asks: Arc<Asks>,
    pub(crate) part: usize,
    pub(crate) of: usize,
    reply: Reply,
    read: Read,
    /// The part's columns as the reply says them.
    pub(crate) schema: SchemaRef,
    pub(crate) terms: String,
    pub(crate) cut: String,
}

impl Coming {
    /// The reply `reply` of the peer `from` to a request for part `part`
    /// of `of`, read as far as the first of its Arrow stream: the columns,
    /// and beside them the terms and the cut. `Err` says why there is no
    /// such beginning.
    async fn begun(from: Arc<Peer>, asks: Arc<Asks>, part: usize, of: usize, mut reply: Reply) -> std::result::Result<Coming, NoPart> {
        let mut read = Read::new();
        let schema = loop {
            if let Some(schema) = read.schema() {
                break schema;
            }
            match reply.chunk().await {
                Ok(Some(bytes)) => read.take(&bytes)?,
                Ok(None) => {
                    return Err(match read.end() {
                        Ok(Whole::No { kind, error }) => NoPart::said(&kind, format!("{error} ({kind})")),
                        Ok(Whole::Yes) => NoPart::peers("the reply ended before the part's columns came"),
                        Err(why) => NoPart::peers(why),
                    })
                }
                Err(failure) => return Err(NoPart::peers(failure.message)),
            }
        };
        let beside = |key: &str| schema.metadata().get(key).cloned().ok_or_else(|| format!("the reply does not say {key} beside its columns"));
        let (terms, cut) = (beside(TERMS)?, beside(CUT)?);
        Ok(Coming { from, asks, part, of, reply, read, schema, terms, cut })
    }

    /// The next batch of the part's rows, `None` once the part has ended
    /// whole. `Err` says why it did not.
    async fn next(&mut self) -> std::result::Result<Option<RecordBatch>, NoPart> {
        loop {
            if let Some(batch) = self.read.next() {
                return Ok(Some(batch));
            }
            match self.reply.chunk().await {
                Ok(Some(bytes)) => self.read.take(&bytes)?,
                Ok(None) => {
                    return match self.read.end()? {
                        Whole::Yes => Ok(None),
                        Whole::No { kind, error } => Err(NoPart::said(&kind, format!("{error} ({kind})"))),
                    }
                }
                Err(failure) => return Err(NoPart::peers(failure.message)),
            }
        }
    }
}

/// The part run by this reader, in the place of a peer that gave none of
/// it: the rows it gives where the question's plan is cut, as one stream,
/// run with what the answer's plan is run with.
pub(crate) type Here = Arc<dyn Fn(Arc<TaskContext>) -> Pin<Box<dyn Future<Output = Result<SendableRecordBatchStream>> + Send>> + Send + Sync>;

/// A part of a question that a peer answers, in the plan of the question's
/// answer: the rows of the peer's reply, as they come.
///
/// The reply puts every column as one that may be without a value, since
/// that is how a part is sent ([`crate::forms`]); the rows are handed on in
/// the columns of the asking reader's own part, which the plan above the
/// cut was made over, and are said to come in the order of the cut where
/// that is a sort, as the reader that sent them was held to its words.
///
/// A part that is lost before any of its rows was handed on is run by this
/// reader in the peer's place (`here`), and nothing of the question is lost
/// for it. One that is lost after is the question's failure ([`Lost`]):
/// its rows are in what was worked out above already.
pub(crate) struct PartExec {
    coming: Mutex<Option<Coming>>,
    said: String,
    /// The terms the part was planned on and the words of its cut, as its
    /// reply says them.
    pub(crate) terms: String,
    pub(crate) cut: String,
    here: Here,
    divided: Arc<Divided>,
    properties: Arc<PlanProperties>,
}

impl fmt::Debug for PartExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "PartExec({})", self.said)
    }
}

impl PartExec {
    /// `coming` in the columns `columns`, which are the asking reader's own
    /// part's where the plan is cut, and in the order `order` where the cut
    /// is a sort. Refused where the reply's columns are others, by name or
    /// by type.
    pub(crate) fn new(coming: Coming, columns: SchemaRef, order: Option<&LexOrdering>, here: Here, divided: Arc<Divided>) -> Result<PartExec> {
        let said_of = |schema: &SchemaRef| -> Vec<String> { schema.fields().iter().map(|field| format!("{} {}", field.name(), field.data_type())).collect() };
        let (theirs, ours) = (said_of(&coming.schema), said_of(&columns));
        if theirs != ours {
            return Err(crate::shared::refused(format!("part {} gives other columns than its cut says: [{}] where the cut is of [{}]", coming.part, theirs.join(", "), ours.join(", "))));
        }
        let ordered = match order {
            Some(order) => EquivalenceProperties::new_with_orderings(columns, [order.clone()]),
            None => EquivalenceProperties::new(columns),
        };
        let properties = PlanProperties::new(ordered, Partitioning::UnknownPartitioning(1), EmissionType::Incremental, Boundedness::Bounded);
        let said = format!("part {} of {}, of the reader at {}", coming.part, coming.of, coming.from.said);
        let (terms, cut) = (coming.terms.clone(), coming.cut.clone());
        Ok(PartExec { coming: Mutex::new(Some(coming)), said, terms, cut, here, divided, properties: Arc::new(properties) })
    }
}

impl DisplayAs for PartExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "PartExec: {}", self.said)
    }
}

/// Where the reading of a part is.
enum Reading {
    /// Of the peer's reply, with whether a row of it was handed on.
    Theirs(Box<Coming>, bool),
    /// Of this reader's own running of the part.
    Ours(SendableRecordBatchStream),
}

impl ExecutionPlan for PartExec {
    fn name(&self) -> &str {
        "PartExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn apply_expressions(&self, _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(self: Arc<Self>, children: Vec<Arc<dyn ExecutionPlan>>) -> Result<Arc<dyn ExecutionPlan>> {
        match children.is_empty() {
            true => Ok(self),
            false => Err(DataFusionError::Internal("PartExec has no input".to_string())),
        }
    }

    fn execute(&self, partition: usize, context: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(DataFusionError::Internal(format!("PartExec has no stream {partition}")));
        }
        // A reply is read once: its bytes are gone when they are read.
        let Some(coming) = self.coming.lock().expect(HELD).take() else {
            return Err(DataFusionError::Internal(format!("{} was asked for twice", self.said)));
        };
        let (columns, here, divided) = (self.schema(), self.here.clone(), self.divided.clone());
        let rows = futures::stream::try_unfold(Reading::Theirs(Box::new(coming), false), move |reading| {
            let (columns, here, divided, context) = (columns.clone(), here.clone(), divided.clone(), context.clone());
            async move {
                use futures::StreamExt;
                let mut reading = reading;
                loop {
                    match reading {
                        Reading::Theirs(mut coming, handed) => match coming.next().await {
                            Ok(Some(batch)) => {
                                let batch = RecordBatch::try_new(columns.clone(), batch.columns().to_vec())?;
                                return Ok(Some((batch, Reading::Theirs(coming, true))));
                            }
                            Ok(None) => return Ok::<_, DataFusionError>(None),
                            Err(why) => {
                                coming.asks.gave_none(&coming.from, &why);
                                let why = why.why;
                                let (from, part, of) = (coming.from.said.clone(), coming.part, coming.of);
                                // The reply is let go of, and with it
                                // what the peer still does for the part.
                                drop(coming);
                                let lost = move |why: String| DataFusionError::External(Box::new(Lost { from: from.clone(), part, of, why }));
                                if handed {
                                    return Err(lost(format!("after some of its rows had come, {why}")));
                                }
                                // Lost with none of its rows handed on:
                                // the part is run here. What stands in
                                // the way of that is told as the loss,
                                // so that the question is asked again
                                // alone and says its own fault, if it
                                // has one.
                                divided.here.fetch_add(1, Relaxed);
                                let ours = here(context.clone()).await.map_err(|err| lost(format!("{why}; and this reader did not run the part in its place: {err}")))?;
                                reading = Reading::Ours(ours);
                            }
                        },
                        Reading::Ours(mut ours) => {
                            return match ours.next().await {
                                Some(Ok(batch)) => Ok(Some((RecordBatch::try_new(columns.clone(), batch.columns().to_vec())?, Reading::Ours(ours)))),
                                Some(Err(err)) => Err(err),
                                None => Ok(None),
                            };
                        }
                    }
                }
            }
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(self.schema(), rows)))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use arrow::array::{Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use bytes::Bytes;
    use futures::StreamExt;
    use http_body_util::BodyExt;
    use hyper::body::Frame;
    use siglake_client::http::{Fault, Handed, Takes};

    use super::*;
    use crate::forms::Written;

    /// A part's reply as a reader writes one: its frames, each as it is
    /// handed to the wire, and the batches of rows it carries. Two batches
    /// of three rows, and the end that counts them.
    fn reply() -> (Vec<Bytes>, Vec<RecordBatch>) {
        let beside = HashMap::from([(TERMS.to_string(), "the terms".to_string()), (CUT.to_string(), "the cut".to_string())]);
        let schema = Arc::new(Schema::new(vec![Field::new("service_name", DataType::Utf8, true), Field::new("n", DataType::Int64, true)]).with_metadata(beside));
        let batch = |from: i64| {
            let names: Vec<String> = (from..from + 3).map(|n| format!("svc-{n}")).collect();
            RecordBatch::try_new(schema.clone(), vec![Arc::new(StringArray::from(names)), Arc::new(Int64Array::from((from..from + 3).collect::<Vec<i64>>()))]).unwrap()
        };
        let batches = vec![batch(0), batch(3)];
        let columns: Vec<String> = schema.fields().iter().map(|field| field.name().clone()).collect();
        let (mut written, first) = Written::begin(Form::Part, &columns, &schema).unwrap();
        let mut frames = vec![first];
        for batch in &batches {
            frames.push(written.rows(batch).unwrap());
        }
        frames.push(written.end(6, false, &json!({"elapsed_ms": 1})).unwrap());
        (frames, batches)
    }

    /// Every batch `read` has, in order.
    fn had(read: &mut Read) -> Vec<RecordBatch> {
        std::iter::from_fn(|| read.next()).collect()
    }

    #[test]
    fn a_parts_reply_is_read_however_its_bytes_arrive() {
        let (frames, batches) = reply();
        let whole: Vec<u8> = frames.iter().flat_map(|frame| frame.to_vec()).collect();
        // All at once, a byte at a time, and in pieces that end within a frame's head and within its bytes.
        for piece in [whole.len(), 1, 5, 9, 64, 1000] {
            let mut read = Read::new();
            assert!(read.schema().is_none());
            let mut came = Vec::new();
            for bytes in whole.chunks(piece) {
                read.take(bytes).unwrap_or_else(|why| panic!("in pieces of {piece}: {why}"));
                came.extend(had(&mut read));
            }
            let schema = read.schema().expect("the columns came");
            assert_eq!((schema.metadata().get(TERMS).map(String::as_str), schema.metadata().get(CUT).map(String::as_str)), (Some("the terms"), Some("the cut")));
            assert_eq!(came, batches, "in pieces of {piece}");
            assert_eq!(read.end(), Ok(Whole::Yes), "in pieces of {piece}");
        }
        // The columns are there when the first frame is, before any row.
        let mut read = Read::new();
        read.take(&frames[0]).unwrap();
        assert!(read.schema().is_some() && read.next().is_none());
    }

    /// What a part is asked with, the deployment's secret and whatever
    /// its question came with, is not written out where the things that
    /// hold them are.
    #[test]
    fn what_a_part_is_asked_with_is_not_shown_where_it_is_written_of() {
        let secret = "what the readers of the tests were all started with";
        let peers = Peers::of(secret.as_bytes()).unwrap();
        let borne = peers.borne();
        assert!(borne.is_sensitive() && borne.as_bytes() == secret.as_bytes());
        let asks = Asks::of(Vec::new(), &peers, 0, LEFT_OUT);
        let token = "a-token-nobody-is-to-read";
        let came = HeaderValue::from_str(&format!("Bearer {token}")).unwrap();
        let bears = crate::Bears::of(&came);
        assert!(bears.header().is_sensitive() && bears.header().as_bytes() == came.as_bytes());
        let within = crate::Within { bears: Some(bears.clone()), ..crate::Within::default() };
        let written = format!("{borne:?} {asks:?} {bears:?} {within:?}");
        assert!(!written.contains(secret) && !written.contains(token), "{written}");
    }

    #[test]
    fn a_reply_that_is_not_a_whole_part_is_told_from_one_that_is() {
        let (frames, _) = reply();
        let read_of = |bytes: &[u8]| {
            let mut read = Read::new();
            read.take(bytes).map(|()| read)
        };
        let upto = |frames: &[Bytes]| -> Vec<u8> { frames.iter().flat_map(|frame| frame.to_vec()).collect() };
        let whole = upto(&frames);
        // Cut short before the frame that says how it ended, and within a frame.
        let short = read_of(&upto(&frames[..3])).unwrap().end().unwrap_err();
        assert!(short.contains("cut short: it does not say how the part ended"), "{short}");
        let within = read_of(&whole[..whole.len() - 3]).unwrap().end().unwrap_err();
        assert!(within.contains("cut short within a frame"), "{within}");
        // An end that counts other rows than came: a batch is missing.
        let fewer = [&frames[..2], &frames[3..]].concat();
        let miscounted = read_of(&upto(&fewer)).unwrap().end().unwrap_err();
        assert!(miscounted.contains("6 rows, and 3 came"), "{miscounted}");
        // And an end that counts none.
        let uncounted = [upto(&frames[..3]), Form::Part.last(r#"{"truncated":false,"stats":{}}"#).to_vec()].concat();
        let uncounted = read_of(&uncounted).unwrap().end().unwrap_err();
        assert!(uncounted.contains("does not say how many rows the part has"), "{uncounted}");
        // What went wrong, said by the reader that answered: no failure of the reply's.
        let wrong = [&frames[..2], &[Form::Part.last(r#"{"error":"the part ran out of room","kind":"memory"}"#)][..]].concat();
        assert_eq!(read_of(&upto(&wrong)).unwrap().end(), Ok(Whole::No { kind: "memory".into(), error: "the part ran out of room".into() }));
        // More after the end, in the same bytes or in the next; a frame of a kind that is not known; and one
        // that says it is longer than a frame is.
        let more = [whole.clone(), frames[1].to_vec()].concat();
        assert!(read_of(&more).unwrap_err().contains("after the one that says how the part ended"));
        let mut read = read_of(&whole).unwrap();
        assert!(read.take(b"x").unwrap_err().contains("more came after"));
        let mut unknown = whole.clone();
        unknown[0] = b'z';
        assert!(read_of(&unknown).unwrap_err().contains("of the kind 122, which is not known"));
        let mut long = vec![PART_ROWS];
        long.extend_from_slice(&(MOST_OF_A_FRAME + 1).to_le_bytes());
        assert!(read_of(&long).unwrap_err().contains("more than a frame has"));
        // A reply that says the part ended whole, and whose Arrow stream ends within a message: half of
        // the second batch's frame, in a frame of its own, and an end that counts the rows that came.
        let rows = &frames[2][FRAME_HEAD..];
        let mut half = vec![PART_ROWS];
        half.extend_from_slice(&((rows.len() / 2) as u64).to_le_bytes());
        half.extend_from_slice(&rows[..rows.len() / 2]);
        let unended = [upto(&frames[..2]), half, Form::Part.last(r#"{"row_count":3,"truncated":false,"stats":{}}"#).to_vec()].concat();
        let unended = read_of(&unended).unwrap().end().unwrap_err();
        assert!(unended.contains("its Arrow stream has no end"), "{unended}");
        // And what is no Arrow stream in a frame of rows.
        let mut nonsense = vec![PART_ROWS];
        nonsense.extend_from_slice(&16u64.to_le_bytes());
        nonsense.extend_from_slice(&[0xff, 0xff, 0xff, 0xff, 8, 0, 0, 0, 9, 9, 9, 9, 9, 9, 9, 9]);
        let mut read = Read::new();
        let told = read.take(&nonsense).err().or_else(|| read.end().err()).expect("no part");
        assert!(told.contains("Arrow stream") || told.contains("cut short"), "{told}");
    }

    /// What takes a request in place of a connection and answers it with
    /// `frames` as a part's reply: the first `whole` of them, and then
    /// nothing more, cut short.
    fn replies(frames: Vec<Bytes>, whole: usize) -> Takes {
        Arc::new(move |_request: hyper::Request<http_body_util::Full<Bytes>>| -> Pin<Box<dyn Future<Output = hyper::Response<Handed>> + Send>> {
            let frames = frames.clone();
            Box::pin(async move {
                let cut = (whole < frames.len()).then(|| Err(Fault::from("cut by the test")));
                let parts = frames.into_iter().take(whole).map(|frame| Ok(Frame::data(frame))).chain(cut);
                let body = http_body_util::StreamBody::new(futures::stream::iter(parts));
                hyper::Response::builder().status(200).header("content-type", Form::Part.content_type()).body(BodyExt::boxed_unsync(body)).unwrap()
            })
        })
    }

    /// The readers of a test, who ask what `takes` answers.
    fn asks(takes: Takes) -> Arc<Asks> {
        let peers = Peers::of(b"what the readers of the tests were all started with").unwrap();
        Arc::new(Asks::of(vec![("a reader of the test".to_string(), Client::within(takes, None))], &peers, 0, Duration::from_secs(60)))
    }

    /// The part a peer of `asks` gives, in the plan of an answer: with
    /// `here` to run in its place, and how often that was called for.
    async fn part_of(asks: &Arc<Asks>, here: Vec<RecordBatch>) -> (std::result::Result<PartExec, String>, Arc<Divided>) {
        part_in(asks, here, None).await
    }

    /// The same, held to `columns` where they are given, and to the
    /// reply's own otherwise.
    async fn part_in(asks: &Arc<Asks>, here: Vec<RecordBatch>, columns: Option<SchemaRef>) -> (std::result::Result<PartExec, String>, Arc<Divided>) {
        let peer = asks.at_hand().remove(0);
        let asking = Asking { sql: "select 1", bears: None, until: None };
        let coming = asks.ask(&peer, &asking, 1, 2, 0, &BTreeMap::new()).begun().await.map_err(|none| none.why);
        let divided = Arc::new(Divided { of: 2, cut: Kind::States, here: Default::default() });
        let ran: Here = Arc::new(move |_task: Arc<TaskContext>| -> Pin<Box<dyn Future<Output = Result<SendableRecordBatchStream>> + Send>> {
            let here = here.clone();
            Box::pin(async move {
                let schema = here[0].schema();
                let rows: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(schema, futures::stream::iter(here.into_iter().map(Ok))));
                Ok(rows)
            })
        });
        let exec = coming.and_then(|coming| {
            let columns = columns.unwrap_or_else(|| Arc::new(Schema::new(coming.schema.fields().iter().map(|field| field.as_ref().clone().with_nullable(false)).collect::<Vec<Field>>())));
            PartExec::new(coming, columns, None, ran, divided.clone()).map_err(|refused| refused.to_string())
        });
        (exec, divided)
    }

    /// What `exec` gives: its batches, and the error it ended with.
    async fn given(exec: PartExec) -> (Vec<RecordBatch>, Option<DataFusionError>) {
        let mut stream = exec.execute(0, Arc::new(TaskContext::default())).unwrap();
        let (mut batches, mut ended) = (Vec::new(), None);
        while let Some(next) = stream.next().await {
            match next {
                Ok(batch) => batches.push(batch),
                Err(err) => ended = Some(err),
            }
        }
        (batches, ended)
    }

    /// The rows of `batches`, by their columns, whatever is said of the
    /// columns beside their values.
    fn lines(batches: &[RecordBatch]) -> Vec<Vec<arrow::array::ArrayRef>> {
        batches.iter().map(|batch| batch.columns().to_vec()).collect()
    }

    #[tokio::test]
    async fn a_part_that_comes_from_a_peer_is_its_rows_in_the_asking_readers_columns() {
        let (frames, batches) = reply();
        let asks = asks(replies(frames.clone(), frames.len()));
        let (exec, divided) = part_of(&asks, vec![batches[0].clone()]).await;
        let exec = exec.unwrap();
        assert_eq!((exec.terms.as_str(), exec.cut.as_str()), ("the terms", "the cut"));
        // In the asking reader's columns, which here may not be without a value as the reply's may.
        assert!(exec.schema().fields().iter().all(|field| !field.is_nullable()));
        let (gave, ended) = given(exec).await;
        assert!(ended.is_none(), "{ended:?}");
        assert_eq!(lines(&gave), lines(&batches));
        assert!(gave.iter().all(|batch| batch.schema().fields().iter().all(|field| !field.is_nullable())));
        // Nothing was run here, and the peer is asked the next question as well.
        assert_eq!((divided.here.load(Relaxed), asks.at_hand().len()), (0, 1));
    }

    #[tokio::test]
    async fn a_part_lost_before_any_of_its_rows_was_handed_on_is_run_here_and_one_lost_after_is_the_questions_failure() {
        let (frames, batches) = reply();
        let here = vec![batches[1].clone()];
        // The reply ends after the columns: nothing of the part was handed on. This reader's own running
        // of the part is what the plan gives, and the peer is left out of the questions that follow.
        let asks_first = asks(replies(frames.clone(), 1));
        let (exec, divided) = part_of(&asks_first, here.clone()).await;
        let (gave, ended) = given(exec.unwrap()).await;
        assert!(ended.is_none(), "{ended:?}");
        assert_eq!((lines(&gave), divided.here.load(Relaxed), asks_first.at_hand().len()), (lines(&here), 1, 0));
        // It ends after its first rows, which were handed on: the question's failure, in words that
        // name the peer and the part, and nothing is run here.
        let asks_later = asks(replies(frames.clone(), 2));
        let (exec, divided) = part_of(&asks_later, here.clone()).await;
        let (gave, ended) = given(exec.unwrap()).await;
        let ended = ended.expect("a part that was lost");
        assert!(lost(&ended), "{ended}");
        let said = ended.to_string();
        assert!(said.contains("part 1 of 2") && said.contains("a reader of the test") && said.contains("after some of its rows had come"), "{said}");
        assert_eq!((lines(&gave), divided.here.load(Relaxed), asks_later.at_hand().len()), (lines(&batches[..1]), 0, 0));
        assert!(matches!(crate::Unanswered::of(ended), crate::Unanswered::Peer(_)));
        // And one whose reader says what went wrong before any row: run here as well. The peer is left
        // out for what it lacks, room or the time it gives a part, and not for a mistake of the asker's,
        // which this reader finds in its own running of the part.
        for (said, at_hand) in [
            (r#"{"error":"the part ran out of room","kind":"memory"}"#, 0),
            (r#"{"error":"the question was given up after 2000 ms","kind":"time"}"#, 0),
            (r#"{"error":"what is no number was to be one","kind":"question"}"#, 1),
        ] {
            let wrong = vec![frames[0].clone(), Form::Part.last(said)];
            let asks_wrong = asks(replies(wrong, 2));
            let (exec, divided) = part_of(&asks_wrong, here.clone()).await;
            let (gave, ended) = given(exec.unwrap()).await;
            assert!(ended.is_none(), "{said}: {ended:?}");
            assert_eq!((lines(&gave), divided.here.load(Relaxed), asks_wrong.at_hand().len()), (lines(&here), 1, at_hand), "{said}");
        }
    }

    /// What takes a request in place of a connection and answers it with
    /// the status `status` and `said`, as a reader that gives no part.
    fn says(status: u16, said: &'static str) -> Takes {
        Arc::new(move |_request: hyper::Request<http_body_util::Full<Bytes>>| -> Pin<Box<dyn Future<Output = hyper::Response<Handed>> + Send>> {
            Box::pin(async move {
                let said = http_body_util::Full::new(Bytes::from_static(said.as_bytes()));
                hyper::Response::builder().status(status).header("content-type", "application/json").body(BodyExt::boxed_unsync(BodyExt::map_err(said, Fault::from))).unwrap()
            })
        })
    }

    #[tokio::test]
    async fn a_peer_is_left_out_for_what_it_lacks_and_not_for_a_mistake_of_the_askers() {
        let asking = Asking { sql: "select 1", bears: None, until: None };
        for (status, said, questions) in [
            // The question's own: this reader finds the same in its own part.
            (400, r#"{"error":"the question does not hold: no column of that name","kind":"question"}"#, true),
            // The peer's: refused, busy, out of the time it gives a part, away from its store, and what says no kind.
            (409, r#"{"error":"a part of the question was refused: of another build","kind":"part"}"#, false),
            (503, r#"{"error":"every place among the long questions is taken","kind":"long"}"#, false),
            (504, r#"{"error":"the question was given up after 2000 ms","kind":"time"}"#, false),
            (503, r#"{"error":"the store did not answer","kind":"store"}"#, false),
            (400, "no words of a reader's", false),
            (400, r#"{"kind":7}"#, false),
        ] {
            let asks = asks(says(status, said));
            let peer = asks.at_hand().remove(0);
            let none = asks.ask(&peer, &asking, 1, 2, 0, &BTreeMap::new()).begun().await.err().expect("no part");
            assert!(none.why.contains(&format!("it replied {status} application/json")) && none.why.contains(said), "{none}");
            assert_eq!(none.questions, questions, "{none}");
            asks.gave_none(&peer, &none);
            assert_eq!(asks.at_hand().len(), usize::from(questions), "{none}");
        }
        // And so of a reply that began as a part's and says what went wrong where its rows would be.
        let (frames, _) = reply();
        for (kind, questions) in [("question", true), ("memory", false)] {
            let wrong = vec![Form::Part.last(&format!(r#"{{"error":"said in the place of the columns","kind":"{kind}"}}"#))];
            let asks = asks(replies(wrong, 1));
            let peer = asks.at_hand().remove(0);
            let none = asks.ask(&peer, &asking, 1, 2, 0, &BTreeMap::new()).begun().await.err().expect("no part");
            assert_eq!((none.why.as_str(), none.questions), (format!("said in the place of the columns ({kind})").as_str(), questions));
        }
        // A reply cut short, which says nothing, is the peer's.
        let asks = asks(replies(frames, 0));
        let peer = asks.at_hand().remove(0);
        assert!(!asks.ask(&peer, &asking, 1, 2, 0, &BTreeMap::new()).begun().await.err().expect("no part").questions);
    }

    #[tokio::test]
    async fn a_part_is_told_the_time_its_question_has_left_and_a_little_more() {
        let (frames, _) = reply();
        // What the peer was sent, as it arrived.
        let told: Arc<Mutex<Vec<Value>>> = Arc::default();
        let takes: Takes = {
            let told = told.clone();
            Arc::new(move |request: hyper::Request<http_body_util::Full<Bytes>>| -> Pin<Box<dyn Future<Output = hyper::Response<Handed>> + Send>> {
                let (told, frames) = (told.clone(), frames.clone());
                Box::pin(async move {
                    let sent = request.into_body().collect().await.expect("a body that is whole").to_bytes();
                    told.lock().unwrap().push(serde_json::from_slice(&sent).unwrap());
                    let body = http_body_util::StreamBody::new(futures::stream::iter(frames.into_iter().map(|frame| Ok::<_, Fault>(Frame::data(frame)))));
                    hyper::Response::builder().status(200).header("content-type", Form::Part.content_type()).body(BodyExt::boxed_unsync(body)).unwrap()
                })
            })
        };
        let asks = asks(takes);
        let peer = asks.at_hand().remove(0);
        let twenty = Duration::from_secs(20);
        // Twenty seconds left; none left, which is not no time at all for the part; and a question
        // with no time of its own, whose part is told none: its reader gives it its own.
        for until in [Some(tokio::time::Instant::now() + twenty), Some(tokio::time::Instant::now()), None] {
            assert!(asks.ask(&peer, &Asking { sql: "select 1", bears: None, until }, 1, 2, 0, &BTreeMap::new()).begun().await.is_ok());
        }
        let told = told.lock().unwrap().clone();
        let more = PART_OVER.as_millis() as u64;
        let left = told[0]["timeout_ms"].as_u64().expect("a time");
        assert!(left > twenty.as_millis() as u64 && left <= twenty.as_millis() as u64 + more, "{}", told[0]);
        assert_eq!(told[1]["timeout_ms"].as_u64(), Some(more), "{}", told[1]);
        assert!(told[2].get("timeout_ms").is_none(), "{}", told[2]);
    }

    #[tokio::test]
    async fn a_reply_that_does_not_begin_as_a_part_gives_none() {
        let (frames, batches) = reply();
        // No reply of a part's kind: what a reader says that refuses one.
        let refuses: Takes = Arc::new(|_request: hyper::Request<http_body_util::Full<Bytes>>| -> Pin<Box<dyn Future<Output = hyper::Response<Handed>> + Send>> {
            Box::pin(async {
                let said = http_body_util::Full::new(Bytes::from_static(br#"{"error":"a part of the question was refused: of another build","kind":"part"}"#));
                hyper::Response::builder().status(409).header("content-type", "application/json").body(BodyExt::boxed_unsync(BodyExt::map_err(said, Fault::from))).unwrap()
            })
        });
        let (exec, _) = part_of(&asks(refuses), batches.clone()).await;
        let why = exec.unwrap_err();
        assert!(why.contains("it replied 409 application/json") && why.contains("of another build"), "{why}");
        // A reply that ends before its columns came, and one whose columns say no terms beside them.
        let (exec, _) = part_of(&asks(replies(frames.clone(), 0)), batches.clone()).await;
        assert!(exec.is_err());
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, true)]));
        let (_, bare) = Written::begin(Form::Part, &["n".to_string()], &schema).unwrap();
        let (exec, _) = part_of(&asks(replies(vec![bare], 1)), batches.clone()).await;
        let why = exec.unwrap_err();
        assert!(why.contains("does not say siglake.part.terms beside its columns"), "{why}");
        // And a part of other columns than the asking reader's own part has where its plan is cut: by
        // a name, or by a type. It is refused as a part cut elsewhere is.
        for other in [Field::new("service", DataType::Utf8, false), Field::new("service_name", DataType::LargeUtf8, false)] {
            let columns = Arc::new(Schema::new(vec![other, Field::new("n", DataType::Int64, false)]));
            let (exec, _) = part_in(&asks(replies(frames.clone(), frames.len())), batches.clone(), Some(columns)).await;
            let why = exec.unwrap_err();
            assert!(why.contains(crate::shared::REFUSED) && why.contains("part 1 gives other columns than its cut says"), "{why}");
        }
    }
}
